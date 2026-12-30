//! Sign-in for Nova: `NOVA_AUTH_MODE=dev` (default, no login) or `oidc`.
//!
//! Nova is only ever an OIDC *client* (contract: stardelt-docs
//! `docs/architecture/identity.md`). In `oidc` mode it
//!
//! - discovers the provider from `NOVA_OIDC_ISSUER` and caches its JWKS, refetching
//!   when a token names an unknown `kid` (rate-limited);
//! - runs the authorization-code flow with PKCE (S256), `state` and `nonce`
//!   (`/api/auth/login` → IdP → `/api/auth/callback`);
//! - keeps tokens in an in-memory, server-side session store; the browser only holds a
//!   signed, `HttpOnly` cookie carrying a random session id;
//! - refreshes the access token **before use** while the session lives: a stored token
//!   with less than its refresh window left is exchanged at the IdP's token endpoint
//!   (the refresh token from sign-in, the client credentials from config), and the
//!   identity is re-derived from the refreshed claims. One sign-in therefore outlives
//!   many access tokens, and a group change takes effect within one token lifetime
//!   instead of at the end of the 8-hour session;
//! - accepts `Authorization: Bearer <access token>` for programmatic access, validated
//!   against the same issuer, audience and keys (a caller's own token: Nova has nothing
//!   to refresh there);
//! - protects every `/api/*` route except `/api/health` and `/api/auth/*`;
//! - an agent pod (`via: agent`) reaches the read operations and the harness's three
//!   (`agent_routes::HARNESS`) only.
//!
//! **Single replica.** Sessions survive a restart when the state store is on
//! (`NOVA_DATABASE_URL`); a scratch that has no token left is refreshed on its first
//! request. More than one replica still needs slice d.
//!
//! Tokens never appear in a URL, a log line or an error message; `Secret` redacts its
//! `Debug` output and no token-holding type derives `Debug`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::{
    Json, Router,
    extract::{Query, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Redirect, Response},
    routing::{get, post},
};
use axum_extra::extract::cookie::{Cookie, Key, SameSite, SignedCookieJar};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use jsonwebtoken::jwk::{Jwk, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use kube::api::{Api, ApiResource, DynamicObject, PostParams};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use stardelt_crds::agent_pod::AgentPod;
use stardelt_crds::deploy_stage::DeployStage;
use tracing::{info, warn};
use url::Url;

use crate::{seal, session_store};

pub const SESSION_COOKIE: &str = "nova_session";
pub const LOGIN_COOKIE: &str = "nova_login";
const LOGIN_COOKIE_PATH: &str = "/api/auth";
/// Absolute session lifetime (a workday), independent of the access token's: the session
/// refreshes its token for as long as it lasts and dies at the cap either way.
const SESSION_TTL: Duration = Duration::from_secs(8 * 60 * 60);
const LOGIN_TTL: Duration = Duration::from_secs(10 * 60);
const MAX_PENDING_LOGINS: usize = 10_000;
const MAX_SESSIONS: usize = 100_000;
const MAX_SESSIONS_PER_PERSON: usize = 8;
/// How long before expiry a token is refreshed. Sized down to half the token's own life
/// for realms that issue short tokens (see `Credentials::refresh_window`).
const REFRESH_SKEW: Duration = Duration::from_secs(60);
/// Access token lifetime assumed when the token endpoint reports neither `expires_in`
/// nor a decodable `exp` (Keycloak's default realm value).
const DEFAULT_ACCESS_TTL: Duration = Duration::from_secs(300);
/// A token with an unknown `kid` triggers a JWKS refetch at most this often.
const JWKS_MIN_REFRESH: Duration = Duration::from_secs(30);
const CLOCK_LEEWAY_SECS: u64 = 60;
const MIN_SESSION_SECRET_BYTES: usize = 32;
const ALLOWED_ALGS: &[Algorithm] = &[
    Algorithm::RS256,
    Algorithm::RS384,
    Algorithm::RS512,
    Algorithm::PS256,
    Algorithm::PS384,
    Algorithm::PS512,
    Algorithm::ES256,
    Algorithm::ES384,
    Algorithm::EdDSA,
];

// ---------------------------------------------------------------------------
// Secrets
// ---------------------------------------------------------------------------

/// A credential that must never be printed. `Debug` is redacted on purpose.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("[redacted]")
    }
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// How Nova decides who you are.
#[derive(Debug)]
pub enum AuthMode {
    /// No login; `/api/me` reports `NOVA_DEV_USER`. The default, forever.
    Dev,
    Oidc(Box<OidcConfig>),
}

/// Which claims carry roles and which values make an admin.
#[derive(Clone, Debug)]
pub struct ClaimConfig {
    /// `NOVA_OIDC_GROUP_CLAIM`, default `groups`.
    pub group_claim: String,
    /// `NOVA_OIDC_ADMIN_GROUP`, default `stardelt-admins`. `None` turns the group
    /// mechanism off (an explicitly empty environment variable); an installation whose
    /// IdP decides administrators elsewhere then reports `admin_group: null`.
    pub admin_group: Option<String>,
    /// `NOVA_OIDC_ADMIN_ROLE`, default = the admin group. Matched against `roles`;
    /// `None` as for `admin_group`.
    pub admin_role: Option<String>,
}

impl Default for ClaimConfig {
    fn default() -> Self {
        Self {
            group_claim: "groups".into(),
            admin_group: Some("stardelt-admins".into()),
            admin_role: Some("stardelt-admins".into()),
        }
    }
}

impl ClaimConfig {
    /// Why this caller is an administrator, and the configured value behind it: the role
    /// first (the precedence `is_admin` uses), then the group. A caller who is not an
    /// administrator still gets the configured precedence — the Profile page shows it only
    /// for administrators — and `None` is reserved for "neither is configured" (#213).
    pub fn admin_source(
        &self,
        roles: &[String],
        groups: &[String],
    ) -> Option<(&'static str, &str)> {
        if let Some(role) = self.admin_role.as_deref()
            && roles.iter().any(|r| r == role)
        {
            return Some(("role", role));
        }
        if let Some(group) = self.admin_group.as_deref()
            && has_group(groups, group)
        {
            return Some(("group", group));
        }
        self.admin_role
            .as_deref()
            .map(|role| ("role", role))
            .or_else(|| self.admin_group.as_deref().map(|group| ("group", group)))
    }
}

#[derive(Clone, Debug)]
pub struct OidcConfig {
    /// As configured; discovery must report the same issuer (modulo a trailing `/`).
    pub issuer: String,
    pub client_id: String,
    pub client_secret: Secret,
    pub scopes: String,
    /// Accepted `aud` values for bearer access tokens; default the client id.
    pub audiences: Vec<String>,
    /// Accepted `aud` values for a deploy principal's token (#57); default `stardelt-deploy`.
    pub deploy_audiences: Vec<String>,
    /// Nova's external origin, e.g. `https://nova.example.com` (no trailing slash).
    pub public_url: String,
    pub claims: ClaimConfig,
    pub session_secret: Secret,
    /// The public client a command line signs in with (device flow); `GET /api/auth/config`
    /// tells it to the client. `None` when `NOVA_OIDC_DEVICE_CLIENT_ID` is unset or blank.
    pub device_client_id: Option<String>,
}

impl OidcConfig {
    pub fn redirect_uri(&self) -> String {
        format!("{}/api/auth/callback", self.public_url)
    }
    /// Cookies are `Secure` whenever Nova is served over HTTPS.
    pub fn secure_cookies(&self) -> bool {
        self.public_url.starts_with("https://")
    }
}

fn is_loopback(u: &Url) -> bool {
    matches!(
        u.host_str(),
        Some("localhost") | Some("127.0.0.1") | Some("[::1]") | Some("::1")
    )
}

/// Plain `http` is accepted only for a loopback host or a Kubernetes Service DNS name in
/// the cluster domain (`*.svc.cluster.local`) — the issuer an ingress-off platform
/// publishes (`http://keycloak.<namespace>.svc.cluster.local:8080/realms/stardelt`).
fn allows_plain_http(u: &Url) -> bool {
    is_loopback(u)
        || u.host_str().is_some_and(|host| {
            let host = host.strip_suffix('.').unwrap_or(host);
            host.ends_with(".svc.cluster.local")
        })
}

pub(crate) fn validate_discovery_endpoint(name: &str, ep: &str) -> Result<(), AuthError> {
    let u = Url::parse(ep)
        .map_err(|_| AuthError::Misconfigured(format!("discovery {name} is not a URL")))?;
    if u.scheme() != "https" && !(u.scheme() == "http" && allows_plain_http(&u)) {
        return Err(AuthError::Misconfigured(format!(
            "discovery {name} is not https (plain http is only accepted for localhost and *.svc.cluster.local)"
        )));
    }
    Ok(())
}

impl AuthMode {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Parse the auth configuration. Any problem in `oidc` mode is an error: Nova
    /// refuses to start rather than run with a half-configured login.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let var = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let required =
            |k: &str| var(k).ok_or_else(|| format!("{k} is required when NOVA_AUTH_MODE=oidc"));

        match var("NOVA_AUTH_MODE").as_deref() {
            None | Some("dev") => return Ok(AuthMode::Dev),
            Some("oidc") => {}
            Some(other) => {
                return Err(format!(
                    "NOVA_AUTH_MODE must be `dev` or `oidc`, got `{other}`"
                ));
            }
        }

        let issuer = required("NOVA_OIDC_ISSUER")?;
        let issuer_url =
            Url::parse(&issuer).map_err(|e| format!("NOVA_OIDC_ISSUER is not a URL: {e}"))?;
        if issuer_url.scheme() != "https"
            && !(issuer_url.scheme() == "http" && allows_plain_http(&issuer_url))
        {
            return Err(
                "NOVA_OIDC_ISSUER must be https:// (plain http is only accepted for localhost and *.svc.cluster.local)"
                    .into(),
            );
        }

        let client_id = required("NOVA_OIDC_CLIENT_ID")?;
        let client_secret = Secret::new(required("NOVA_OIDC_CLIENT_SECRET")?);

        let session_secret = required("NOVA_SESSION_SECRET")?;
        if session_secret.len() < MIN_SESSION_SECRET_BYTES {
            return Err(format!(
                "NOVA_SESSION_SECRET must be at least {MIN_SESSION_SECRET_BYTES} bytes (e.g. `openssl rand -base64 48`)"
            ));
        }

        let public_url = required("NOVA_PUBLIC_URL")?;
        let parsed =
            Url::parse(&public_url).map_err(|e| format!("NOVA_PUBLIC_URL is not a URL: {e}"))?;
        if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
            return Err(
                "NOVA_PUBLIC_URL must be an http(s) origin, e.g. https://nova.example.com".into(),
            );
        }
        if parsed.path() != "/" || parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(
                "NOVA_PUBLIC_URL must be an origin without a path, e.g. https://nova.example.com"
                    .into(),
            );
        }
        let public_url = parsed.origin().ascii_serialization();

        let scopes = var("NOVA_OIDC_SCOPES").unwrap_or_else(|| "openid profile email".into());
        if !scopes.split_whitespace().any(|s| s == "openid") {
            return Err("NOVA_OIDC_SCOPES must include `openid`".into());
        }

        let audiences = var("NOVA_OIDC_AUDIENCES")
            .map(|a| {
                a.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|a| !a.is_empty())
            .unwrap_or_else(|| vec![client_id.clone()]);

        let deploy_audiences = var("NOVA_OIDC_DEPLOY_AUDIENCES")
            .map(|a| {
                a.split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
            })
            .filter(|a| !a.is_empty())
            .unwrap_or_else(|| vec!["stardelt-deploy".to_string()]);

        // An administrator mechanism is on by default; an explicitly empty value turns
        // it off, which is the configuration that reports `admin_group: null` (#213).
        let raw = |k: &str| get(k).map(|v| v.trim().to_string());
        let admin_group = match raw("NOVA_OIDC_ADMIN_GROUP").as_deref() {
            None => Some("stardelt-admins".to_string()),
            Some("") => None,
            Some(group) => Some(group.to_string()),
        };
        let claims = ClaimConfig {
            group_claim: var("NOVA_OIDC_GROUP_CLAIM").unwrap_or_else(|| "groups".into()),
            admin_role: match raw("NOVA_OIDC_ADMIN_ROLE").as_deref() {
                None => admin_group.clone(),
                Some("") => None,
                Some(role) => Some(role.to_string()),
            },
            admin_group,
        };

        Ok(AuthMode::Oidc(Box::new(OidcConfig {
            issuer,
            client_id,
            client_secret,
            scopes,
            audiences,
            deploy_audiences,
            public_url,
            claims,
            session_secret: Secret::new(session_secret),
            device_client_id: var("NOVA_OIDC_DEVICE_CLIENT_ID"),
        })))
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Every variant's message is safe to log and to show: none carries a token.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("not signed in")]
    Unauthenticated,
    #[error("invalid token: {0}")]
    InvalidToken(&'static str),
    #[error("token signed by an unknown key")]
    UnknownKey,
    #[error("identity provider unavailable: {0}")]
    ProviderUnavailable(String),
    #[error("identity provider misconfigured: {0}")]
    Misconfigured(String),
    #[error("the cluster API did not answer: {0}")]
    ClusterUnavailable(String),
    #[error("internal error: {0}")]
    Internal(&'static str),
    #[error("this view is for platform administrators")]
    Forbidden,
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        let msg = self.to_string();
        match self {
            AuthError::Unauthenticated | AuthError::InvalidToken(_) | AuthError::UnknownKey => {
                let challenge = if matches!(self, AuthError::Unauthenticated) {
                    "Bearer"
                } else {
                    "Bearer error=\"invalid_token\""
                };
                (
                    StatusCode::UNAUTHORIZED,
                    [(header::WWW_AUTHENTICATE, challenge)],
                    Json(serde_json::json!({
                        "error": "unauthenticated",
                        "detail": msg,
                        "login": "/api/auth/login",
                    })),
                )
                    .into_response()
            }
            AuthError::Forbidden => (
                StatusCode::FORBIDDEN,
                Json(serde_json::json!({
                    "error": "forbidden",
                    "detail": msg,
                    "hint": "membership is decided by the identity provider's admin group",
                })),
            )
                .into_response(),
            AuthError::ProviderUnavailable(_)
            | AuthError::Misconfigured(_)
            | AuthError::ClusterUnavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({ "error": msg })),
            )
                .into_response(),
            AuthError::Internal(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({ "error": msg })),
            )
                .into_response(),
        }
    }
}

// ---------------------------------------------------------------------------
// Claims → identity
// ---------------------------------------------------------------------------

/// Who the caller is, as the IdP says. `sub` is the only field to persist.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Identity {
    pub sub: String,
    /// `preferred_username` → `email` → `upn` → `name` → `sub`.
    pub display_name: String,
    pub email: Option<String>,
    pub name: Option<String>,
    pub groups: Vec<String>,
    pub roles: Vec<String>,
    /// Entra put a reference instead of the groups (too many to fit the token).
    pub groups_overage: bool,
    pub is_admin: bool,
}

impl Identity {
    /// The one person of `dev` mode, where nobody signs in: `NOVA_DEV_USER`, an administrator
    /// with no groups. One of the two constructors outside the tests that build an `Identity`
    /// by hand; the other is [`Identity::system`].
    pub fn dev_admin(user: &str) -> Self {
        Identity {
            sub: user.to_string(),
            display_name: user.to_string(),
            email: None,
            name: None,
            groups: Vec::new(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: true,
        }
    }

    /// A platform job's identity: an administrator with no groups, for a route that needs a
    /// caller where no person is in the path (for example the table-health collector).
    pub fn system(display: &str) -> Self {
        Identity {
            sub: display.to_string(),
            display_name: display.to_string(),
            email: None,
            name: None,
            groups: Vec::new(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: true,
        }
    }

    /// Whether this person is a member of `group` (exact name, as the token carries it).
    pub fn in_group(&self, group: &str) -> bool {
        self.groups.iter().any(|g| g == group)
    }
}

/// The caller of a route: the signed-in principal's identity in `oidc` mode, the dev-mode
/// administrator ([`Identity::dev_admin`]) when nobody signs in.
pub fn caller_identity(dev_user: &str, principal: Option<&Principal>) -> Identity {
    principal
        .map(|p| p.identity.clone())
        .unwrap_or_else(|| Identity::dev_admin(dev_user))
}

/// What a resource server needs beyond the identity: the token's granted scopes and the
/// client it was issued to (`azp`, OIDC Core 2 §2). `None` when the IdP sets no `azp`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BearerFacts {
    pub scopes: Vec<String>,
    pub client_id: Option<String>,
    /// Set by the in-Nova Agent when it calls a tool on the person's behalf (nova#2471): the
    /// conversation the call belongs to and the model endpoint that answered. A call from an
    /// outside MCP client carries `None`.
    pub agent: Option<AgentContext>,
}

/// The agent's context around one tool call: which conversation, which model endpoint, and
/// which mode the question was answered in (`ask` or `agent`, #2874).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentContext {
    pub conversation_id: Option<i64>,
    pub endpoint: String,
    pub mode: String,
    /// The Agent plan (agent_action id) that authorised this call; set only when an approved plan runs a step (#2872 Q2).
    pub approval_id: Option<String>,
}

fn claim_str(claims: &Value, key: &str) -> Option<String> {
    claims
        .get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// A claim holding a list of strings; a single string counts as a one-item list.
fn claim_list(claims: &Value, key: &str) -> Vec<String> {
    match claims.get(key) {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        Some(Value::String(s)) if !s.is_empty() => vec![s.clone()],
        _ => Vec::new(),
    }
}

/// The token's granted scopes. Keycloak (RFC 6749) sends `scope` as one space-separated
/// string; Entra sends `scp` the same way, and an IdP may send an array. Unknown = none.
pub fn claim_scopes(claims: &Value) -> Vec<String> {
    for key in ["scope", "scp"] {
        match claims.get(key) {
            Some(Value::String(s)) => {
                return s.split_whitespace().map(str::to_string).collect();
            }
            Some(Value::Array(_)) => return claim_list(claims, key),
            _ => {}
        }
    }
    Vec::new()
}

/// Entra ID "group overage": when a user is in more groups than fit the token, Entra
/// omits the group claim and sets `_claim_names.groups` (or `hasgroups: true`).
/// Nova does not call Graph to resolve it; it treats the user as having no groups.
fn groups_overage(claims: &Value, group_claim: &str) -> bool {
    let names = claims.get("_claim_names");
    let named = |k: &str| names.and_then(|n| n.get(k)).is_some();
    let hasgroups = matches!(claims.get("hasgroups"), Some(Value::Bool(true)))
        || claims.get("hasgroups").and_then(Value::as_str) == Some("true");
    named(group_claim) || named("groups") || hasgroups
}

/// Group names match exactly, or with Keycloak's leading `/` (full group path).
pub(crate) fn has_group(groups: &[String], wanted: &str) -> bool {
    groups
        .iter()
        .any(|g| g == wanted || g.strip_prefix('/') == Some(wanted))
}

/// Admin decision. Precedence: the `roles` claim (Entra app roles) is checked first
/// against `admin_role`, then the configured group claim against `admin_group`;
/// either grants admin. An overage never grants anything. An unset mechanism (empty
/// `NOVA_OIDC_ADMIN_GROUP` / `NOVA_OIDC_ADMIN_ROLE`) grants nothing.
pub fn is_admin(roles: &[String], groups: &[String], cfg: &ClaimConfig) -> bool {
    cfg.admin_role
        .as_deref()
        .is_some_and(|role| roles.iter().any(|r| r == role))
        || cfg
            .admin_group
            .as_deref()
            .is_some_and(|group| has_group(groups, group))
}

pub fn identity_from_claims(claims: &Value, cfg: &ClaimConfig) -> Result<Identity, AuthError> {
    let sub = claim_str(claims, "sub").ok_or(AuthError::InvalidToken("missing sub"))?;
    let email = claim_str(claims, "email");
    let name = claim_str(claims, "name");
    let display_name = claim_str(claims, "preferred_username")
        .or_else(|| email.clone())
        .or_else(|| claim_str(claims, "upn"))
        .or_else(|| name.clone())
        .unwrap_or_else(|| sub.clone());

    let overage = groups_overage(claims, &cfg.group_claim);
    let groups = if overage {
        warn!(
            sub = %sub,
            claim = %cfg.group_claim,
            "group overage in token (too many groups for the IdP to include) — treating as no groups; \
             use app roles or a group filter on the IdP app registration"
        );
        Vec::new()
    } else {
        claim_list(claims, &cfg.group_claim)
    };
    let roles = claim_list(claims, "roles");
    let is_admin = is_admin(&roles, &groups, cfg);

    Ok(Identity {
        sub,
        display_name,
        email,
        name,
        groups,
        roles,
        groups_overage: overage,
        is_admin,
    })
}

// ---------------------------------------------------------------------------
// JWT verification
// ---------------------------------------------------------------------------

/// What a token must satisfy beyond its signature.
pub struct Expect<'a> {
    pub issuer: &'a str,
    pub audiences: &'a [String],
    pub client_id: &'a str,
    /// The token is an ID token: `typ: ID` is expected, `nonce` (when we sent one) must
    /// match, and with several audiences `azp` must be us. `false` for an access token,
    /// where `typ: ID` instead means someone is passing an ID token as a credential.
    pub id_token: bool,
    /// `Some` for an ID token from our own code exchange: the `nonce` we sent. A refresh
    /// response carries no nonce, which is not a mismatch.
    pub nonce: Option<&'a str>,
}

fn jwt_reason(e: &jsonwebtoken::errors::Error) -> &'static str {
    use jsonwebtoken::errors::ErrorKind as K;
    match e.kind() {
        K::ExpiredSignature => "expired",
        K::ImmatureSignature => "not yet valid",
        K::InvalidIssuer => "wrong issuer",
        K::InvalidAudience => "wrong audience",
        K::InvalidSignature => "bad signature",
        K::InvalidAlgorithm | K::InvalidAlgorithmName => "algorithm not allowed",
        K::MissingRequiredClaim(_) => "missing required claim",
        _ => "malformed",
    }
}

fn select_key<'k>(keys: &'k [Jwk], kid: Option<&str>) -> Result<&'k Jwk, AuthError> {
    let signing = |k: &&Jwk| !matches!(k.common.public_key_use, Some(PublicKeyUse::Encryption));
    match kid {
        Some(kid) => keys
            .iter()
            .filter(signing)
            .find(|k| k.common.key_id.as_deref() == Some(kid))
            .ok_or(AuthError::UnknownKey),
        None => {
            let mut it = keys.iter().filter(signing);
            match (it.next(), it.next()) {
                (Some(only), None) => Ok(only),
                _ => Err(AuthError::UnknownKey),
            }
        }
    }
}

/// Decode the header and pick the signing key for one token.
fn signing_key(
    token: &str,
    keys: &[Jwk],
) -> Result<(jsonwebtoken::Header, DecodingKey), AuthError> {
    let header = decode_header(token).map_err(|_| AuthError::InvalidToken("malformed"))?;
    if !ALLOWED_ALGS.contains(&header.alg) {
        return Err(AuthError::InvalidToken("algorithm not allowed"));
    }
    let jwk = select_key(keys, header.kid.as_deref())?;
    if let Some(key_alg) = jwk.common.key_algorithm
        && key_alg.to_string() != format!("{:?}", header.alg)
    {
        return Err(AuthError::InvalidToken("algorithm does not match key"));
    }
    let key = DecodingKey::from_jwk(jwk).map_err(|_| AuthError::InvalidToken("unusable key"))?;
    Ok((header, key))
}

/// Verify signature, `iss`, `aud`, `exp`/`nbf` (with leeway) and, for ID tokens,
/// `nonce` and `azp`. Returns the claims.
pub fn verify_jwt(token: &str, keys: &[Jwk], expect: &Expect<'_>) -> Result<Value, AuthError> {
    let (header, key) = signing_key(token, keys)?;
    let mut v = Validation::new(header.alg);
    v.algorithms = vec![header.alg];
    v.set_issuer(&[expect.issuer]);
    v.set_audience(expect.audiences);
    v.set_required_spec_claims(&["exp", "iss", "aud", "sub"]);
    v.leeway = CLOCK_LEEWAY_SECS;
    v.validate_nbf = true;

    let claims = decode::<Value>(token, &key, &v)
        .map_err(|e| AuthError::InvalidToken(jwt_reason(&e)))?
        .claims;

    if expect.id_token {
        if let Some(nonce) = expect.nonce
            && claims.get("nonce").and_then(Value::as_str) != Some(nonce)
        {
            return Err(AuthError::InvalidToken("nonce mismatch"));
        }
        // OIDC Core 3.1.3.7: with several audiences, `azp` must be us.
        let multi_aud = claims
            .get("aud")
            .and_then(Value::as_array)
            .is_some_and(|a| a.len() > 1);
        match claims.get("azp").and_then(Value::as_str) {
            Some(azp) if azp != expect.client_id => {
                return Err(AuthError::InvalidToken("wrong authorized party"));
            }
            None if multi_aud => return Err(AuthError::InvalidToken("missing azp")),
            _ => {}
        }
    } else if claims.get("typ").and_then(Value::as_str) == Some("ID") {
        // Keycloak marks ID tokens `typ: ID`; they are not API credentials.
        return Err(AuthError::InvalidToken("ID token used as access token"));
    }
    Ok(claims)
}

/// Verify a client-credentials access token from our own issuer: signature, `iss`,
/// `exp`/`nbf`, `sub` and `azp == client_id`. Any `aud` is accepted because a service
/// principal's token carries the audiences of its downstream APIs, not Nova's.
pub(crate) fn verify_client_jwt(
    token: &str,
    keys: &[Jwk],
    issuer: &str,
    client_id: &str,
) -> Result<Value, AuthError> {
    let (header, key) = signing_key(token, keys)?;
    let mut v = Validation::new(header.alg);
    v.algorithms = vec![header.alg];
    v.set_issuer(&[issuer]);
    v.validate_aud = false;
    v.set_required_spec_claims(&["exp", "iss", "sub"]);
    v.leeway = CLOCK_LEEWAY_SECS;
    v.validate_nbf = true;

    let claims = decode::<Value>(token, &key, &v)
        .map_err(|e| AuthError::InvalidToken(jwt_reason(&e)))?
        .claims;
    if claims.get("typ").and_then(Value::as_str) == Some("ID") {
        return Err(AuthError::InvalidToken("ID token used as access token"));
    }
    match claims.get("azp").and_then(Value::as_str) {
        Some(azp) if azp == client_id => {}
        Some(_) => return Err(AuthError::InvalidToken("wrong authorized party")),
        None => return Err(AuthError::InvalidToken("missing authorized party")),
    }
    Ok(claims)
}

// ---------------------------------------------------------------------------
// Provider: discovery + JWKS cache
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Deserialize)]
pub struct Discovery {
    pub issuer: String,
    pub authorization_endpoint: String,
    pub token_endpoint: String,
    pub jwks_uri: String,
    #[serde(default)]
    pub end_session_endpoint: Option<String>,
    #[serde(default)]
    pub token_endpoint_auth_methods_supported: Option<Vec<String>>,
}

impl Discovery {
    /// Check a discovery document against the configured issuer.
    pub fn validate(&self, configured_issuer: &str) -> Result<(), AuthError> {
        if self.issuer.trim_end_matches('/') != configured_issuer.trim_end_matches('/') {
            return Err(AuthError::Misconfigured(format!(
                "discovery reports issuer `{}`, but NOVA_OIDC_ISSUER is `{}` (for Entra ID use \
                 https://login.microsoftonline.com/<tenant-id>/v2.0)",
                self.issuer, configured_issuer
            )));
        }
        validate_discovery_endpoint("authorization_endpoint", &self.authorization_endpoint)?;
        validate_discovery_endpoint("token_endpoint", &self.token_endpoint)?;
        validate_discovery_endpoint("jwks_uri", &self.jwks_uri)?;
        if let Some(end_session_endpoint) = &self.end_session_endpoint {
            validate_discovery_endpoint("end_session_endpoint", end_session_endpoint)?;
        }
        Ok(())
    }

    /// RFC 8414: absent means `client_secret_basic`. Prefer `post` when offered — it
    /// avoids the form-encoding pitfalls of secrets in a Basic header.
    fn use_secret_post(&self) -> bool {
        self.token_endpoint_auth_methods_supported
            .as_ref()
            .is_some_and(|m| m.iter().any(|x| x == "client_secret_post"))
    }
}

#[derive(Default)]
struct JwksCache {
    keys: Arc<Vec<Jwk>>,
    fetched_at: Option<Instant>,
}

pub struct Provider {
    http: reqwest::Client,
    issuer: String,
    discovery: tokio::sync::RwLock<Option<Arc<Discovery>>>,
    jwks: tokio::sync::RwLock<JwksCache>,
}

impl Provider {
    pub fn new(http: reqwest::Client, issuer: String) -> Self {
        Self {
            http,
            issuer,
            discovery: tokio::sync::RwLock::new(None),
            jwks: tokio::sync::RwLock::new(JwksCache::default()),
        }
    }

    /// The discovery document, fetched once and cached. A failed fetch is retried on
    /// the next call; until then sign-in and bearer access fail (closed).
    pub async fn discovery(&self) -> Result<Arc<Discovery>, AuthError> {
        if let Some(d) = self.discovery.read().await.as_ref() {
            return Ok(d.clone());
        }
        let mut slot = self.discovery.write().await;
        if let Some(d) = slot.as_ref() {
            return Ok(d.clone());
        }
        let url = format!(
            "{}/.well-known/openid-configuration",
            self.issuer.trim_end_matches('/')
        );
        let doc: Discovery = self
            .http
            .get(&url)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| AuthError::ProviderUnavailable(format!("discovery at {url}: {e}")))?
            .json()
            .await
            .map_err(|e| {
                AuthError::Misconfigured(format!("discovery at {url} is not valid: {e}"))
            })?;
        doc.validate(&self.issuer)?;
        let doc = Arc::new(doc);
        *slot = Some(doc.clone());
        Ok(doc)
    }

    async fn fetch_jwks(&self, jwks_uri: &str) -> Result<Vec<Jwk>, AuthError> {
        #[derive(Deserialize)]
        struct RawSet {
            keys: Vec<Value>,
        }
        let raw: RawSet = self
            .http
            .get(jwks_uri)
            .timeout(Duration::from_secs(10))
            .send()
            .await
            .and_then(|r| r.error_for_status())
            .map_err(|e| AuthError::ProviderUnavailable(format!("JWKS: {e}")))?
            .json()
            .await
            .map_err(|e| AuthError::ProviderUnavailable(format!("JWKS is not valid: {e}")))?;
        // Skip keys this library cannot parse (e.g. exotic encryption keys) instead of
        // rejecting the whole set.
        Ok(raw
            .keys
            .into_iter()
            .filter_map(|k| serde_json::from_value::<Jwk>(k).ok())
            .collect())
    }

    /// Cached keys; `refresh` refetches unless the cache is younger than
    /// `JWKS_MIN_REFRESH` (so random `kid`s cannot hammer the IdP).
    async fn keys(&self, disc: &Discovery, refresh: bool) -> Result<Arc<Vec<Jwk>>, AuthError> {
        {
            let c = self.jwks.read().await;
            if let Some(at) = c.fetched_at
                && (!refresh || at.elapsed() < JWKS_MIN_REFRESH)
            {
                return Ok(c.keys.clone());
            }
        }
        let mut c = self.jwks.write().await;
        if let Some(at) = c.fetched_at
            && at.elapsed() < JWKS_MIN_REFRESH
        {
            return Ok(c.keys.clone());
        }
        let keys = Arc::new(self.fetch_jwks(&disc.jwks_uri).await?);
        c.keys = keys.clone();
        c.fetched_at = Some(Instant::now());
        Ok(keys)
    }

    /// Verify a JWT from this provider, refetching the JWKS once on an unknown `kid`.
    async fn verify_with(
        &self,
        disc: &Discovery,
        token: &str,
        expect: &Expect<'_>,
    ) -> Result<Value, AuthError> {
        let keys = self.keys(disc, false).await?;
        match verify_jwt(token, &keys, expect) {
            Err(AuthError::UnknownKey) => {
                let keys = self.keys(disc, true).await?;
                verify_jwt(token, &keys, expect)
            }
            other => other,
        }
    }

    /// Verify an access token presented to Nova as a credential: `aud` must be one of
    /// `audiences`, and an ID token is refused.
    pub async fn verify(
        &self,
        token: &str,
        audiences: &[String],
        client_id: &str,
    ) -> Result<Value, AuthError> {
        let disc = self.discovery().await?;
        let expect = Expect {
            issuer: &disc.issuer,
            audiences,
            client_id,
            id_token: false,
            nonce: None,
        };
        self.verify_with(&disc, token, &expect).await
    }

    /// Verify a client-credentials token from this issuer against the issuer's JWKS:
    /// signature, `iss`, `exp`/`nbf` and `azp == client_id` (any `aud` is accepted).
    pub(crate) async fn verify_client_token(
        &self,
        token: &str,
        client_id: &str,
    ) -> Result<Value, AuthError> {
        let disc = self.discovery().await?;
        let keys = self.keys(&disc, false).await?;
        match verify_client_jwt(token, &keys, &disc.issuer, client_id) {
            Err(AuthError::UnknownKey) => {
                let keys = self.keys(&disc, true).await?;
                verify_client_jwt(token, &keys, &disc.issuer, client_id)
            }
            other => other,
        }
    }

    /// Verify an ID token issued to this client: signature, `iss`, `aud` = the client,
    /// `exp` and, when we sent one, `nonce`. `nonce: None` is a refresh response — it
    /// carries no nonce, and requiring one would reject every refresh.
    pub async fn verify_id_token(
        &self,
        token: &str,
        client_id: &str,
        nonce: Option<&str>,
    ) -> Result<Value, AuthError> {
        let disc = self.discovery().await?;
        let audiences = [client_id.to_string()];
        let expect = Expect {
            issuer: &disc.issuer,
            audiences: &audiences,
            client_id,
            id_token: true,
            nonce,
        };
        self.verify_with(&disc, token, &expect).await
    }
}

// ---------------------------------------------------------------------------
// CI tokens: GitHub Actions' own OIDC token as a deploy credential (#1845)
// ---------------------------------------------------------------------------

/// GitHub Actions' token issuer (#1868); a `DeployStage` opts in by its `spec.subject`.
pub const GITHUB_ACTIONS_ISSUER: &str = "https://token.actions.githubusercontent.com";

/// The payload of a JWT without checking it: only `iss` and `jti` are read from this,
/// and both are checked against a verified token afterwards.
fn unverified_claims(token: &str) -> Option<Value> {
    let payload = token.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Verifies GitHub Actions' OIDC tokens for a `DeployStage` (#1845 slice 1).
pub struct CiTokens {
    provider: Provider,
    issuer: String,
    /// `jti` -> first seen. A token lives 5 minutes; a process-local set is enough for
    /// one Nova replica and must move to the state store when Nova runs more.
    seen: tokio::sync::Mutex<std::collections::HashMap<String, Instant>>,
}

impl CiTokens {
    pub fn new(http: reqwest::Client) -> Self {
        Self::with_issuer(http, GITHUB_ACTIONS_ISSUER.to_string())
    }

    pub fn with_issuer(http: reqwest::Client, issuer: String) -> Self {
        Self {
            provider: Provider::new(http, issuer.clone()),
            issuer,
            seen: Default::default(),
        }
    }

    /// The stage a verified token deploys to, or the reason it is not one.
    pub async fn stage_for(
        &self,
        token: &str,
        stages: &[DeployStage],
    ) -> Result<String, AuthError> {
        let claims = unverified_claims(token).ok_or(AuthError::Unauthenticated)?;
        if claims.get("iss").and_then(Value::as_str) != Some(self.issuer.as_str()) {
            return Err(AuthError::Unauthenticated);
        }
        let audiences: Vec<String> = stages
            .iter()
            .map(|stage| stage.spec.audience.clone())
            .collect();
        if audiences.is_empty() {
            return Err(AuthError::Unauthenticated);
        }
        // A token that names none of the stages' audiences cannot match one: refuse it
        // before the discovery request, and check the verified `aud` below either way.
        let claimed_aud = claims.get("aud").map(audiences_of).unwrap_or_default();
        if !claimed_aud.iter().any(|a| audiences.contains(a)) {
            return Err(AuthError::Unauthenticated);
        }
        let verified = self.provider.verify(token, &audiences, "").await?;
        let jti = verified
            .get("jti")
            .and_then(Value::as_str)
            .ok_or(AuthError::Unauthenticated)?;
        let subject = verified
            .get("sub")
            .and_then(Value::as_str)
            .ok_or(AuthError::Unauthenticated)?;
        let aud = verified.get("aud").map(audiences_of).unwrap_or_default();
        let stage = stages
            .iter()
            .find_map(|stage| {
                let name = stage.metadata.name.as_deref()?;
                (stage.spec.subject == subject && aud.iter().any(|a| a == &stage.spec.audience))
                    .then(|| name.to_string())
            })
            .ok_or(AuthError::Unauthenticated)?;
        let mut seen = self.seen.lock().await;
        let now = Instant::now();
        seen.retain(|_, at| now.duration_since(*at) < Duration::from_secs(600));
        if seen.contains_key(jti) {
            return Err(AuthError::Unauthenticated);
        }
        seen.insert(jti.to_string(), now);
        Ok(stage)
    }
}

/// A JWT's `aud` in either form the standard allows (a string, or a list).
fn audiences_of(value: &Value) -> Vec<String> {
    match value {
        Value::String(s) => vec![s.clone()],
        Value::Array(a) => a
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        _ => Vec::new(),
    }
}

// ---------------------------------------------------------------------------
// Bearer validation (a trait so the middleware can be tested without an IdP)
// ---------------------------------------------------------------------------

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub trait BearerValidator: Send + Sync {
    fn validate<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Identity, AuthError>>;
    /// Validate against an audience list other than the browser's (the MCP resource).
    fn validate_for<'a>(
        &'a self,
        token: &'a str,
        _audiences: &'a [String],
    ) -> BoxFuture<'a, Result<Identity, AuthError>> {
        self.validate(token)
    }

    /// Like `validate_for`, also returning the token's granted scopes (`scope`/`scp`).
    /// The default carries none, which is what a validator that does not read claims gets.
    fn validate_for_scopes<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<(Identity, Vec<String>), AuthError>> {
        Box::pin(async move { Ok((self.validate_for(token, audiences).await?, Vec::new())) })
    }

    /// Like `validate_for_scopes`, also naming the client the token was issued to.
    /// The default carries no client id; a validator that reads claims overrides it.
    fn validate_for_facts<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<(Identity, BearerFacts), AuthError>> {
        Box::pin(async move {
            let (identity, scopes) = self.validate_for_scopes(token, audiences).await?;
            Ok((
                identity,
                BearerFacts {
                    scopes,
                    client_id: None,
                    agent: None,
                },
            ))
        })
    }

    /// The browser's credential check, also naming the client the token was issued to
    /// (`azp`). The audience is the validator's own, the one [`validate`] uses — the
    /// browser passes no audience of its own.
    fn validate_browser_facts<'a>(
        &'a self,
        token: &'a str,
    ) -> BoxFuture<'a, Result<(Identity, BearerFacts), AuthError>> {
        Box::pin(async move {
            Ok((
                self.validate(token).await?,
                BearerFacts {
                    scopes: Vec::new(),
                    client_id: None,
                    agent: None,
                },
            ))
        })
    }
}

struct OidcBearer {
    provider: Arc<Provider>,
    audiences: Vec<String>,
    deploy_audiences: Vec<String>,
    client_id: String,
    claims: ClaimConfig,
}

impl OidcBearer {
    /// Verify an access token, accepting a deploy principal's own audience when its `azp` names a
    /// stage (#1038). Nothing else changes: a token with a foreign `azp` is still `wrong audience`.
    async fn verify_any(&self, token: &str) -> Result<Value, AuthError> {
        match self
            .provider
            .verify(token, &self.audiences, &self.client_id)
            .await
        {
            Err(AuthError::InvalidToken("wrong audience")) if !self.deploy_audiences.is_empty() => {
                let claims = self
                    .provider
                    .verify(token, &self.deploy_audiences, &self.client_id)
                    .await?;
                match claim_str(&claims, "azp")
                    .as_deref()
                    .and_then(|azp| deploy_stage(Some(azp)))
                {
                    Some(_) => Ok(claims),
                    None => Err(AuthError::InvalidToken("wrong audience")),
                }
            }
            other => other,
        }
    }
}

impl BearerValidator for OidcBearer {
    fn validate<'a>(&'a self, token: &'a str) -> BoxFuture<'a, Result<Identity, AuthError>> {
        Box::pin(async move {
            let claims = self.verify_any(token).await?;
            identity_from_claims(&claims, &self.claims)
        })
    }

    fn validate_for<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<Identity, AuthError>> {
        Box::pin(async move {
            let claims = self
                .provider
                .verify(token, audiences, &self.client_id)
                .await?;
            identity_from_claims(&claims, &self.claims)
        })
    }

    fn validate_for_scopes<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<(Identity, Vec<String>), AuthError>> {
        Box::pin(async move {
            let claims = self
                .provider
                .verify(token, audiences, &self.client_id)
                .await?;
            let identity = identity_from_claims(&claims, &self.claims)?;
            Ok((identity, claim_scopes(&claims)))
        })
    }

    fn validate_for_facts<'a>(
        &'a self,
        token: &'a str,
        audiences: &'a [String],
    ) -> BoxFuture<'a, Result<(Identity, BearerFacts), AuthError>> {
        Box::pin(async move {
            let claims = self
                .provider
                .verify(token, audiences, &self.client_id)
                .await?;
            let identity = identity_from_claims(&claims, &self.claims)?;
            Ok((
                identity,
                BearerFacts {
                    scopes: claim_scopes(&claims),
                    client_id: claim_str(&claims, "azp"),
                    agent: None,
                },
            ))
        })
    }

    fn validate_browser_facts<'a>(
        &'a self,
        token: &'a str,
    ) -> BoxFuture<'a, Result<(Identity, BearerFacts), AuthError>> {
        Box::pin(async move {
            let claims = self.verify_any(token).await?;
            let identity = identity_from_claims(&claims, &self.claims)?;
            Ok((
                identity,
                BearerFacts {
                    scopes: claim_scopes(&claims),
                    client_id: claim_str(&claims, "azp"),
                    agent: None,
                },
            ))
        })
    }
}

// ---------------------------------------------------------------------------
// Sessions and in-flight logins (in memory, single replica)
// ---------------------------------------------------------------------------

/// Tokens from the code exchange or a refresh, kept server-side and never returned.
///
/// No `Debug` on purpose (it holds `Secret`s). The only way a token leaves the process
/// is the `Authorization` header `upstream_authorization` builds for an upstream service.
struct TokenSet {
    access_token: Secret,
    /// Kept for a future end-session call; Nova deliberately does not put it in a URL.
    #[allow(dead_code)]
    id_token: Option<Secret>,
    refresh_token: Option<Secret>,
}

impl TokenSet {
    /// What to store from a token response: the previous value of anything the response
    /// omits (the ID token is optional on a refresh, and not every IdP rotates the
    /// refresh token).
    fn from_response(response: TokenResponse, previous: Option<&TokenSet>) -> Self {
        Self {
            access_token: Secret::new(response.access_token),
            id_token: response
                .id_token
                .map(Secret::new)
                .or_else(|| previous.and_then(|p| p.id_token.clone())),
            refresh_token: response
                .refresh_token
                .map(Secret::new)
                .or_else(|| previous.and_then(|p| p.refresh_token.clone())),
        }
    }
}

/// A session's mutable state: replaced on every successful refresh.
struct Credentials {
    identity: Identity,
    tokens: TokenSet,
    /// When `tokens.access_token` stops being accepted by Trino and the catalog.
    ///
    /// `Instant`, not `SystemTime`: the only question ever asked is "how much longer",
    /// and a monotonic clock cannot be stepped by NTP. The token's own `exp` is read
    /// once, to size the lifetime — it is never compared against our clock.
    expires_at: Instant,
    /// The lifetime the IdP reported, kept to size the refresh window.
    lifetime: Duration,
}

impl Credentials {
    fn new(identity: Identity, tokens: TokenSet, lifetime: Duration) -> Self {
        Self {
            identity,
            tokens,
            expires_at: Instant::now() + lifetime,
            lifetime,
        }
    }

    /// Refresh *before use*: true once the stored token is inside its refresh window.
    /// There is no timer and no background task, and a request that still has plenty of
    /// token left never calls the token endpoint.
    fn needs_refresh(&self) -> bool {
        self.expires_at.saturating_duration_since(Instant::now()) <= self.refresh_window()
    }

    /// A minute, but never more than half the token's own life: a realm that issues 60 s
    /// tokens refreshes half-way through them instead of on every single request.
    fn refresh_window(&self) -> Duration {
        REFRESH_SKEW.min(self.lifetime / 2)
    }
}

/// A session's credentials as they live in the state store: sealed, never plain text.
/// No `Debug` on purpose — it holds the tokens.
#[derive(Serialize, Deserialize)]
struct StoredCredentials {
    identity: Identity,
    access_token: String,
    id_token: Option<String>,
    refresh_token: Option<String>,
    /// When `access_token` stops being accepted, in Unix seconds.
    access_expires_unix: u64,
    /// The lifetime the IdP reported, in seconds — it sizes the refresh window after a load.
    lifetime_secs: u64,
}

impl StoredCredentials {
    fn from_credentials(c: &Credentials) -> Self {
        let remaining = c
            .expires_at
            .saturating_duration_since(Instant::now())
            .as_secs();
        Self {
            identity: c.identity.clone(),
            access_token: c.tokens.access_token.expose().to_string(),
            id_token: c.tokens.id_token.as_ref().map(|s| s.expose().to_string()),
            refresh_token: c
                .tokens
                .refresh_token
                .as_ref()
                .map(|s| s.expose().to_string()),
            access_expires_unix: unix_now() + remaining,
            lifetime_secs: c.lifetime.as_secs(),
        }
    }

    /// An access token that ended while Nova was down comes back with zero remaining, so
    /// the first request after the restart refreshes it (`needs_refresh`).
    fn into_credentials(self) -> Credentials {
        let remaining = self.access_expires_unix.saturating_sub(unix_now());
        Credentials {
            identity: self.identity,
            tokens: TokenSet {
                access_token: Secret::new(self.access_token),
                id_token: self.id_token.map(Secret::new),
                refresh_token: self.refresh_token.map(Secret::new),
            },
            expires_at: Instant::now() + Duration::from_secs(remaining),
            lifetime: Duration::from_secs(self.lifetime_secs),
        }
    }
}

struct Session {
    /// Absolute session deadline (`SESSION_TTL`). A refresh never moves it — the point
    /// of refreshing is that one sign-in outlives many access tokens, not that it lives
    /// forever.
    expires: Instant,
    /// The same deadline as wall clock (Unix seconds), so `/api/me` can tell the browser
    /// when it must sign in again. Recorded once, at sign-in, from the same deadline.
    expires_unix: u64,
    /// One lock per session for everything mutable. It is what makes "exactly one
    /// refresh per expiring session" true under concurrent requests: Keycloak rotates
    /// refresh tokens, so spending one twice would invalidate the session. The lock is
    /// held across the token endpoint call on purpose; only this session waits, other
    /// sessions are unaffected.
    credentials: tokio::sync::Mutex<Credentials>,
}

#[derive(Default)]
pub struct SessionStore {
    inner: Mutex<HashMap<String, Arc<Session>>>,
    /// `sub` -> that person's session ids, oldest first. The agent pod has no cookie; this is
    /// how a token tied to a person finds their newest live session. A hint only: an id is
    /// dropped the first time `find_by_sub` walks past it while `find` no longer has it.
    subs: Mutex<HashMap<String, Vec<String>>>,
}

impl SessionStore {
    fn insert(&self, credentials: Credentials) -> Result<String, AuthError> {
        let id = random_token(32)?;
        let sub = credentials.identity.sub.clone();
        let mut m = self
            .inner
            .lock()
            .map_err(|_| AuthError::Internal("session store"))?;
        let now = Instant::now();
        m.retain(|_, s| s.expires > now);
        if m.len() >= MAX_SESSIONS {
            return Err(AuthError::Internal("too many sessions"));
        }
        m.insert(
            id.clone(),
            Arc::new(Session {
                expires: now + SESSION_TTL,
                expires_unix: unix_now() + SESSION_TTL.as_secs(),
                credentials: tokio::sync::Mutex::new(credentials),
            }),
        );
        self.remember(&sub, &id);
        Ok(id)
    }

    /// Record a session id for its person, newest last, keeping the list bounded.
    fn remember(&self, sub: &str, id: &str) {
        if let Ok(mut subs) = self.subs.lock() {
            let ids = subs.entry(sub.to_string()).or_default();
            ids.push(id.to_string());
            if ids.len() > MAX_SESSIONS_PER_PERSON {
                let extra = ids.len() - MAX_SESSIONS_PER_PERSON;
                ids.drain(..extra);
            }
        }
    }

    /// Put a session loaded from the state store under the id its cookie carries: no new
    /// id and no new deadline (both are the stored session's).
    fn insert_loaded(
        &self,
        id: String,
        expires: Instant,
        expires_unix: u64,
        credentials: Credentials,
    ) -> Option<Arc<Session>> {
        let sub = credentials.identity.sub.clone();
        let mut m = self.inner.lock().ok()?;
        let now = Instant::now();
        m.retain(|_, s| s.expires > now);
        if m.len() >= MAX_SESSIONS {
            return None;
        }
        let session = Arc::new(Session {
            expires,
            expires_unix,
            credentials: tokio::sync::Mutex::new(credentials),
        });
        m.insert(id.clone(), session.clone());
        self.remember(&sub, &id);
        Some(session)
    }

    /// The live session for this cookie, if any. Expired sessions are dropped here
    /// rather than by a sweeper task.
    fn find(&self, id: &str) -> Option<Arc<Session>> {
        let mut m = self.inner.lock().ok()?;
        if m.get(id).is_some_and(|s| s.expires <= Instant::now()) {
            m.remove(id);
        }
        m.get(id).cloned()
    }

    /// The id of the person's newest live session. Two browsers give two sessions; signing
    /// out of the newest must not lock the person's agent pod out of the older one.
    fn find_by_sub(&self, sub: &str) -> Option<String> {
        // Copy the ids out before `find` locks `inner`: no path holds `subs` and `inner`
        // at once.
        let ids = self.subs.lock().ok()?.get(sub).cloned()?;
        let mut dead = Vec::new();
        let mut found = None;
        for id in ids.iter().rev() {
            if self.find(id).is_some() {
                found = Some(id.clone());
                break;
            }
            dead.push(id.clone());
        }
        if let Ok(mut subs) = self.subs.lock() {
            let mut empty = false;
            if let Some(ids) = subs.get_mut(sub) {
                ids.retain(|id| !dead.contains(id));
                empty = ids.is_empty();
            }
            if empty {
                subs.remove(sub);
            }
        }
        found
    }

    fn remove(&self, id: &str) {
        if let Ok(mut m) = self.inner.lock() {
            m.remove(id);
        }
        if let Ok(mut subs) = self.subs.lock() {
            for ids in subs.values_mut() {
                ids.retain(|other| other != id);
            }
            subs.retain(|_, ids| !ids.is_empty());
        }
    }
}

/// Seconds since the Unix epoch: the one wall-clock fact a session records, for the
/// browser's "you sign in again then" (#213). Durations are still measured on `Instant`.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// How long the access token in a token response is good for, and where that number
/// comes from: `expires_in`, else the token's own `exp`, else a conservative default.
fn access_token_lifetime(response: &TokenResponse) -> Duration {
    let seconds = expires_in_secs(response.expires_in.as_ref())
        .or_else(|| access_token_exp(&response.access_token));
    match seconds {
        Some(seconds) => Duration::from_secs(seconds),
        None => {
            warn!(
                "the token endpoint reported neither `expires_in` nor a decodable `exp`; \
                 assuming a {DEFAULT_ACCESS_TTL:?} access token"
            );
            DEFAULT_ACCESS_TTL
        }
    }
}

/// RFC 6749 says `expires_in` is a number; IdPs that send a string exist.
fn expires_in_secs(value: Option<&Value>) -> Option<u64> {
    match value? {
        Value::Number(n) => n.as_u64().or_else(|| n.as_f64().map(|f| f.max(0.0) as u64)),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// `exp` of an access token, in seconds from now. The signature is deliberately not
/// verified: the token came from the IdP's token endpoint seconds ago over TLS, and this
/// only schedules the next refresh. Nothing here is logged.
fn access_token_exp(token: &str) -> Option<u64> {
    let payload = token.split('.').nth(1)?;
    let bytes = URL_SAFE_NO_PAD.decode(payload).ok()?;
    let claims: Value = serde_json::from_slice(&bytes).ok()?;
    claims
        .get("exp")?
        .as_u64()
        .map(|exp| exp.saturating_sub(jsonwebtoken::get_current_timestamp()))
}

struct PendingLogin {
    verifier: Secret,
    nonce: String,
    return_to: String,
    created: Instant,
}

#[derive(Default)]
struct PendingStore {
    inner: Mutex<HashMap<String, PendingLogin>>,
}

impl PendingStore {
    fn insert(&self, state: String, p: PendingLogin) -> Result<(), AuthError> {
        let mut m = self
            .inner
            .lock()
            .map_err(|_| AuthError::Internal("login store"))?;
        m.retain(|_, p| p.created.elapsed() < LOGIN_TTL);
        if m.len() >= MAX_PENDING_LOGINS {
            return Err(AuthError::ProviderUnavailable(
                "too many sign-ins in flight".into(),
            ));
        }
        m.insert(state, p);
        Ok(())
    }

    /// One-shot: a `state` can complete at most one login.
    fn take(&self, state: &str) -> Option<PendingLogin> {
        let p = self.inner.lock().ok()?.remove(state)?;
        (p.created.elapsed() < LOGIN_TTL).then_some(p)
    }
}

fn random_token(bytes: usize) -> Result<String, AuthError> {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf).map_err(|_| AuthError::Internal("no randomness"))?;
    Ok(URL_SAFE_NO_PAD.encode(buf))
}

/// RFC 7636 S256: BASE64URL(SHA256(verifier)).
pub fn pkce_challenge(verifier: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()))
}

/// Only same-origin relative paths: `/x`, never `//host`, `/\host`, `https://…`, or a
/// path back into `/api/auth/`. Anything else becomes `/`.
pub fn safe_return_to(raw: Option<&str>) -> String {
    let Some(p) = raw else { return "/".into() };
    let ok = p.starts_with('/')
        && !p.starts_with("//")
        && !p.contains('\\')
        && !p.chars().any(|c| c.is_control())
        && p.len() <= 2048
        && !p.starts_with("/api/auth/");
    if ok { p.to_string() } else { "/".into() }
}

// ---------------------------------------------------------------------------
// Auth state, cookies, middleware
// ---------------------------------------------------------------------------

/// The deploy stage a token was issued to: `stardelt-deploy-<stage>` in `azp`, else `None` (#57).
pub fn deploy_stage(client_id: Option<&str>) -> Option<&str> {
    client_id
        .and_then(|id| id.strip_prefix("stardelt-deploy-"))
        .filter(|stage| !stage.is_empty())
}

/// Who made this request and how. Inserted into request extensions by the middleware.
#[derive(Clone, Debug)]
pub struct Principal {
    pub identity: Identity,
    /// `session` (browser cookie), `bearer` (Authorization header from the CLI or MCP),
    /// `ci` (a deploy stage's GitHub token) or `agent` (an agent pod acting for a person).
    pub via: &'static str,
    /// The token this principal presented. It is passed upstream **only** when
    /// `NOVA_FORWARD_IDENTITY` is on, and never logged or returned — `Secret` redacts.
    pub access_token: Option<Secret>,
    /// The token's `azp`: the client it was issued to. `None` for a browser session and for
    /// a token whose IdP sets no `azp`. A `stardelt-deploy-<stage>` value marks a deploy
    /// principal (#57), which `require_auth` confines to the deployment routes and
    /// `deployments.rs` confines to that stage.
    pub client_id: Option<String>,
}

/// What `/api/me` reports beyond the identity (#213): why this caller is an
/// administrator, and when the sign-in behind the request ends. Inserted into request
/// extensions by `require_auth`, next to the `Principal`; no other route reads it, and
/// it never carries a token.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MeFacts {
    /// `"group"` or `"role"`: which configured value decided this caller's admin
    /// status. `None` when neither is configured.
    pub admin_by: Option<&'static str>,
    /// The group name or role value `admin_by` refers to.
    pub admin_group: Option<String>,
    /// Unix seconds at which the browser session can no longer be renewed. `None` for
    /// a bearer call, which has no session; never the access token's own `exp`.
    pub session_expires_at: Option<u64>,
}

pub struct AuthState {
    pub config: OidcConfig,
    pub provider: Arc<Provider>,
    bearer: Arc<dyn BearerValidator>,
    /// GitHub Actions' tokens, verified for a `DeployStage` (#1845).
    ci: CiTokens,
    sessions: SessionStore,
    pending: PendingStore,
    key: Key,
    /// The state store (`NOVA_DATABASE_URL`); `None` keeps sessions in memory only.
    db: Option<sqlx::PgPool>,
    /// Seals a session's tokens before they reach the state store.
    sealer: seal::Sealer,
}

impl AuthState {
    pub fn new(config: OidcConfig, http: reqwest::Client, db: Option<sqlx::PgPool>) -> Arc<Self> {
        let ci = CiTokens::new(http.clone());
        let provider = Arc::new(Provider::new(http, config.issuer.clone()));
        let bearer = Arc::new(OidcBearer {
            provider: provider.clone(),
            audiences: config.audiences.clone(),
            deploy_audiences: config.deploy_audiences.clone(),
            client_id: config.client_id.clone(),
            claims: config.claims.clone(),
        });
        Self::with_validator_and_ci(config, provider, bearer, ci, db)
    }

    pub fn with_validator(
        config: OidcConfig,
        provider: Arc<Provider>,
        bearer: Arc<dyn BearerValidator>,
        db: Option<sqlx::PgPool>,
    ) -> Arc<Self> {
        let ci = CiTokens::with_issuer(provider.http.clone(), GITHUB_ACTIONS_ISSUER.to_string());
        Self::with_validator_and_ci(config, provider, bearer, ci, db)
    }

    fn with_validator_and_ci(
        config: OidcConfig,
        provider: Arc<Provider>,
        bearer: Arc<dyn BearerValidator>,
        ci: CiTokens,
        db: Option<sqlx::PgPool>,
    ) -> Arc<Self> {
        // `from_lookup` guarantees >= 32 bytes, which `derive_from` requires.
        let key = Key::derive_from(config.session_secret.expose().as_bytes());
        let sealer = seal::Sealer::from_secret(config.session_secret.expose().as_bytes());
        Arc::new(Self {
            config,
            provider,
            bearer,
            ci,
            sessions: SessionStore::default(),
            pending: PendingStore::default(),
            key,
            db,
            sealer,
        })
    }

    /// Seal a session's credentials for the row its id hashes to.
    fn seal_credentials(&self, session_id: &str, creds: &Credentials) -> Option<Vec<u8>> {
        let plain = serde_json::to_vec(&StoredCredentials::from_credentials(creds)).ok()?;
        self.sealer
            .seal(&plain, session_store::id_hash(session_id).as_bytes())
            .ok()
    }

    /// Write a session through to the state store: best effort, never a reason to fail a
    /// sign-in or a request (the in-memory session works without the store).
    async fn persist_session(&self, session_id: &str, creds: &Credentials, expires_unix: u64) {
        let Some(sealed) = self.seal_credentials(session_id, creds) else {
            return;
        };
        session_store::save(
            self.db.as_ref(),
            &session_store::id_hash(session_id),
            &sealed,
            expires_unix as i64,
            unix_now() as i64,
        )
        .await;
    }

    fn jar(&self, headers: &HeaderMap) -> SignedCookieJar {
        SignedCookieJar::from_headers(headers, self.key.clone())
    }

    fn cookie(&self, name: &'static str, value: String, path: &'static str) -> Cookie<'static> {
        Cookie::build((name, value))
            .path(path)
            .http_only(true)
            .same_site(SameSite::Lax)
            .secure(self.config.secure_cookies())
            .build()
    }

    fn removal(name: &'static str, path: &'static str) -> Cookie<'static> {
        Cookie::build((name, "")).path(path).build()
    }

    /// Bearer first (an invalid bearer is a 401, never a fallback to the cookie),
    /// then the session cookie.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<(Principal, MeFacts), AuthError> {
        if let Some(authz) = headers.get(header::AUTHORIZATION) {
            let value = authz.to_str().map_err(|_| AuthError::Unauthenticated)?;
            let token = match value.split_once(' ') {
                Some((scheme, t))
                    if scheme.eq_ignore_ascii_case("bearer") && !t.trim().is_empty() =>
                {
                    t.trim()
                }
                _ => return Err(AuthError::Unauthenticated),
            };
            let (identity, token_facts) = self.bearer.validate_browser_facts(token).await?;
            // A bearer call has no session: there is nothing to end, so no session end —
            // and never the token's own `exp`.
            let facts = self.me_facts(&identity, None);
            return Ok((
                Principal {
                    identity,
                    via: "bearer",
                    access_token: Some(Secret(token.to_string())),
                    client_id: token_facts.client_id,
                },
                facts,
            ));
        }
        let jar = self.jar(headers);
        let id = jar.get(SESSION_COOKIE).ok_or(AuthError::Unauthenticated)?;
        let (identity, access_token, session_expires_at) =
            self.session_credentials(id.value()).await?;
        let facts = self.me_facts(&identity, session_expires_at);
        Ok((
            Principal {
                identity,
                via: "session",
                access_token,
                client_id: None,
            },
            facts,
        ))
    }

    /// A GitHub Actions token as the `DeployStage` it deploys: `client_id` carries
    /// `stardelt-deploy-<stage>`, so `require_auth` applies the existing deploy rules (#1845).
    pub async fn authenticate_ci(
        &self,
        token: &str,
        stages: &[DeployStage],
    ) -> Result<(Principal, MeFacts), AuthError> {
        let stage = self.ci.stage_for(token, stages).await?;
        let identity = Identity {
            sub: format!("ci:{stage}"),
            display_name: format!("CI deploy principal ({stage})"),
            email: None,
            name: None,
            groups: Vec::new(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: false,
        };
        let facts = self.me_facts(&identity, None);
        Ok((
            Principal {
                identity,
                via: "ci",
                access_token: Some(Secret(token.to_string())),
                client_id: Some(format!("stardelt-deploy-{stage}")),
            },
            facts,
        ))
    }

    /// The MCP endpoint's bearer check: `Authorization: Bearer` only (never the session
    /// cookie), validated against `audiences` instead of the browser's.
    pub async fn authenticate_bearer_for(
        &self,
        headers: &HeaderMap,
        audiences: &[String],
    ) -> Result<Principal, AuthError> {
        Ok(self
            .authenticate_bearer_for_scopes(headers, audiences)
            .await?
            .0)
    }

    /// The same check, also returning the token's granted scopes. `/mcp` requires one.
    pub async fn authenticate_bearer_for_scopes(
        &self,
        headers: &HeaderMap,
        audiences: &[String],
    ) -> Result<(Principal, Vec<String>), AuthError> {
        let (principal, facts) = self
            .authenticate_bearer_for_facts(headers, audiences)
            .await?;
        Ok((principal, facts.scopes))
    }

    /// The MCP endpoint's bearer check with the token's scopes and client (`azp`).
    pub async fn authenticate_bearer_for_facts(
        &self,
        headers: &HeaderMap,
        audiences: &[String],
    ) -> Result<(Principal, BearerFacts), AuthError> {
        let value = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .ok_or(AuthError::Unauthenticated)?;
        let Some((scheme, token)) = value.split_once(' ') else {
            return Err(AuthError::Unauthenticated);
        };
        if !scheme.eq_ignore_ascii_case("bearer") || token.trim().is_empty() {
            return Err(AuthError::Unauthenticated);
        }
        let token = token.trim();
        let (identity, facts) = self.bearer.validate_for_facts(token, audiences).await?;
        Ok((
            Principal {
                identity,
                via: "bearer",
                access_token: Some(Secret(token.to_string())),
                client_id: facts.client_id.clone(),
            },
            facts,
        ))
    }

    /// What `/api/me` reports beyond the identity: the administrator decision and, for a
    /// browser session, the end of the session's absolute lifetime. `session_end` is
    /// already Unix seconds.
    fn me_facts(&self, identity: &Identity, session_end: Option<u64>) -> MeFacts {
        let source = self
            .config
            .claims
            .admin_source(&identity.roles, &identity.groups);
        MeFacts {
            admin_by: source.map(|(by, _)| by),
            admin_group: source.map(|(_, value)| value.to_string()),
            session_expires_at: session_end,
        }
    }

    /// The identity, access token and session end behind a session cookie, refreshing the
    /// token first when it is inside its refresh window.
    ///
    /// Every session-cookie request goes through here, so `/api/me`, the admin check and
    /// the token forwarded to Trino and the catalog all see the same, current identity.
    async fn session_credentials(
        &self,
        id: &str,
    ) -> Result<(Identity, Option<Secret>, Option<u64>), AuthError> {
        let session = match self.sessions.find(id) {
            Some(session) => session,
            // A restart emptied the map; the state store may still have the session.
            None => self
                .load_session(id)
                .await
                .ok_or(AuthError::Unauthenticated)?,
        };
        // The absolute deadline is fixed at sign-in; a refresh never moves it.
        let ends_at = Some(session.expires_unix);
        let mut creds = session.credentials.lock().await;
        if creds.needs_refresh() {
            if let Err(reason) = self.refresh_session(&mut creds).await {
                // Any failure means the IdP will not vouch for this session any more
                // (revoked, or the refresh token is spent). Drop it and answer like any
                // other signed-out request, so the browser gets a clean sign-in instead
                // of a loop of 500s.
                drop(creds);
                self.sessions.remove(id);
                session_store::delete(self.db.as_ref(), &session_store::id_hash(id)).await;
                info!(reason = %reason, "session refresh failed — signing the session out");
                return Err(AuthError::Unauthenticated);
            }
            info!(
                sub = %creds.identity.sub,
                admin = creds.identity.is_admin,
                "refreshed the session's access token"
            );
            // The refresh rotated the tokens; the row must carry the new ones or a
            // restart would replay the spent refresh token.
            let expires_unix = session.expires_unix;
            self.persist_session(id, &creds, expires_unix).await;
        }
        Ok((
            creds.identity.clone(),
            Some(creds.tokens.access_token.clone()),
            ends_at,
        ))
    }

    /// The principal behind an agent pod's projected token (#2384 slice 3a): the API server decides
    /// whether the token is real and for which pod; the `AgentPod` says whose it is; that person's
    /// live session supplies the identity and the access token the rest of Nova acts with.
    ///
    /// Every refusal is `Unauthenticated` (a 401 the pod relays to its person) and is logged with
    /// its own reason, never with the token. A cluster API that cannot be asked is
    /// `ClusterUnavailable` (503): the pod retries, and the person is not told to sign in again.
    pub(crate) async fn authenticate_agent_pod(
        &self,
        token: &str,
        app: &crate::AppState,
    ) -> Result<Principal, AuthError> {
        let Some(client) = app.kube.clone() else {
            info!("an agent pod token arrived but Nova has no cluster connection");
            return Err(AuthError::ClusterUnavailable(
                "Nova has no cluster connection".into(),
            ));
        };
        let review = k8s_openapi::api::authentication::v1::TokenReview {
            spec: k8s_openapi::api::authentication::v1::TokenReviewSpec {
                audiences: Some(vec![AGENT_TOKEN_AUDIENCE.to_string()]),
                token: token.to_string(),
            },
            ..Default::default()
        };
        let answer = match Api::<k8s_openapi::api::authentication::v1::TokenReview>::all(
            client.clone(),
        )
        .create(&PostParams::default(), &review)
        .await
        {
            Ok(answer) => answer,
            Err(e) => {
                info!(error = %e, "the agent token review could not be asked; refusing the token");
                return Err(AuthError::ClusterUnavailable(format!(
                    "the token review could not be asked: {e}"
                )));
            }
        };
        let status = answer.status.ok_or(AuthError::Unauthenticated)?;
        let audiences = status.audiences.unwrap_or_default();
        if !status.authenticated.unwrap_or(false)
            || !audiences.iter().any(|a| a == AGENT_TOKEN_AUDIENCE)
        {
            info!("an agent pod token was not authenticated for `{AGENT_TOKEN_AUDIENCE}`");
            return Err(AuthError::Unauthenticated);
        }
        let namespace = crate::cluster::namespace();
        let user = status.user.ok_or(AuthError::Unauthenticated)?;
        let prefix = format!("system:serviceaccount:{namespace}:agent-");
        let Some(name) = user
            .username
            .as_deref()
            .and_then(|u| u.strip_prefix(prefix.as_str()))
        else {
            info!("an agent pod token is not a per-person agent ServiceAccount");
            return Err(AuthError::Unauthenticated);
        };
        // A bound token names the pod the kubelet minted it for. The operator writes that name into
        // `status.podName`; a pod somebody else started with the same ServiceAccount does not match.
        let pod_name = user
            .extra
            .as_ref()
            .and_then(|extra| extra.get("authentication.kubernetes.io/pod-name"))
            .and_then(|values| values.first())
            .cloned()
            .ok_or(AuthError::Unauthenticated)?;
        let api: Api<DynamicObject> =
            Api::namespaced_with(client, &namespace, &ApiResource::erase::<AgentPod>(&()));
        let object = match api.get(name).await {
            Ok(object) => object,
            Err(kube::Error::Api(answer)) if answer.code == 404 => {
                info!(agent_pod = %name, "an agent pod token names no `AgentPod`; refusing it");
                return Err(AuthError::Unauthenticated);
            }
            Err(e) => {
                info!(agent_pod = %name, error = %e, "the agent pod could not be read; the cluster API did not answer");
                return Err(AuthError::ClusterUnavailable(e.to_string()));
            }
        };
        if object.data["status"]["podName"].as_str() != Some(pod_name.as_str()) {
            info!(agent_pod = %name, pod = %pod_name, "an agent pod token is not the pod the operator recorded; refusing it");
            return Err(AuthError::Unauthenticated);
        }
        // The token also names the pod's UID, and the operator records the UID of the pod it
        // created. A pod that merely took the recorded name has another UID and is refused.
        let pod_uid = user
            .extra
            .as_ref()
            .and_then(|extra| extra.get("authentication.kubernetes.io/pod-uid"))
            .and_then(|values| values.first())
            .cloned()
            .ok_or(AuthError::Unauthenticated)?;
        if object.data["status"]["podUid"].as_str() != Some(pod_uid.as_str()) {
            info!(agent_pod = %name, pod = %pod_name, "an agent pod token is not from the pod the operator recorded; refusing it");
            return Err(AuthError::Unauthenticated);
        }
        let owner = object.data["spec"]["owner"]
            .as_str()
            .ok_or(AuthError::Unauthenticated)?;
        let (identity, access_token) = self.session_credentials_for_person(owner).await?;
        if identity.sub != owner {
            info!(agent_pod = %name, "the agent's person has a session for another subject; refusing it");
            return Err(AuthError::Unauthenticated);
        }
        Ok(Principal {
            identity,
            via: "agent",
            access_token: Some(access_token),
            client_id: None,
        })
    }

    /// The person's current identity and access token, through the one path that refreshes.
    async fn session_credentials_for_person(
        &self,
        sub: &str,
    ) -> Result<(Identity, Secret), AuthError> {
        let id = self
            .sessions
            .find_by_sub(sub)
            .ok_or(AuthError::Unauthenticated)?;
        let (identity, token, _) = self.session_credentials(&id).await?;
        let token = token.ok_or(AuthError::Unauthenticated)?;
        Ok((identity, token))
    }

    /// The session behind `id` from the state store when it is not in memory: the restart
    /// case. A value that does not open (another secret, or a new layout) is deleted and the
    /// request signs in again, exactly as when the cookie key changes.
    async fn load_session(&self, id: &str) -> Option<Arc<Session>> {
        let hash = session_store::id_hash(id);
        let now = unix_now() as i64;
        let stored = session_store::load(self.db.as_ref(), &hash, now).await?;
        let parsed = self
            .sealer
            .open(&stored.sealed, hash.as_bytes())
            .ok()
            .and_then(|plain| serde_json::from_slice::<StoredCredentials>(&plain).ok());
        let Some(creds) = parsed else {
            session_store::delete(self.db.as_ref(), &hash).await;
            return None;
        };
        let remaining = (stored.expires_at - now).max(0) as u64;
        self.sessions.insert_loaded(
            id.to_string(),
            Instant::now() + Duration::from_secs(remaining),
            stored.expires_at as u64,
            creds.into_credentials(),
        )
    }

    /// Exchange the session's refresh token at the IdP and replace its identity and
    /// tokens. The caller holds the session's credential lock, so the refresh token is
    /// spent at most once per expiring session.
    ///
    /// The error is a reason safe to log; it never contains a token.
    async fn refresh_session(&self, creds: &mut Credentials) -> Result<(), String> {
        let Some(refresh_token) = creds.tokens.refresh_token.clone() else {
            return Err("the session holds no refresh token".into());
        };
        let disc = self.provider.discovery().await.map_err(|e| e.to_string())?;
        let answer = token_request(
            self,
            &disc,
            vec![
                ("grant_type", "refresh_token"),
                ("refresh_token", refresh_token.expose()),
            ],
        )
        .await?;
        // Identity first: it needs the tokens the response just carried, before they are
        // merged with the stored set.
        let identity = self.identity_of_refresh(&answer).await?;
        let lifetime = access_token_lifetime(&answer);
        let tokens = TokenSet::from_response(answer, Some(&creds.tokens));
        creds.identity = identity;
        creds.tokens = tokens;
        creds.expires_at = Instant::now() + lifetime;
        creds.lifetime = lifetime;
        Ok(())
    }

    /// The identity a refresh describes: the new ID token, or — when the IdP sends none
    /// — the new access token. Both are verified.
    ///
    /// If neither can be verified and turned into an identity, the refresh *fails*: Nova
    /// will not keep serving an identity it can no longer prove, which is what makes a
    /// demotion take effect instead of lingering for the life of the session.
    async fn identity_of_refresh(&self, answer: &TokenResponse) -> Result<Identity, String> {
        let claims = match answer.id_token.as_deref() {
            // No nonce: a refresh response carries none, and demanding one would reject
            // every refresh.
            Some(id_token) => self
                .provider
                .verify_id_token(id_token, &self.config.client_id, None)
                .await
                .map_err(|e| format!("refreshed ID token rejected: {e}"))?,
            None => self
                .provider
                .verify(
                    &answer.access_token,
                    &self.config.audiences,
                    &self.config.client_id,
                )
                .await
                .map_err(|e| format!("refreshed access token rejected: {e}"))?,
        };
        identity_from_claims(&claims, &self.config.claims).map_err(|e| e.to_string())
    }
}

/// The state of [`require_auth`]: the identity provider, plus the app state the person
/// directory (`people::touch`) writes through. One value because `from_fn_with_state`
/// takes a single state type.
#[derive(Clone)]
pub struct AuthContext {
    pub auth: Arc<AuthState>,
    pub app: Arc<crate::AppState>,
}

/// The routes a deploy principal may call (#57): the deployment routes, the CLI's `me`, and the
/// two reads a bundle plan makes before the plan (`GET /api/catalog/catalogs` for the
/// production-catalog guard, `POST /api/pipelines/validate` for the create rules). Both write
/// nothing; every write outside `/api/deployments` stays refused.
pub(crate) fn deploy_route(path: &str) -> bool {
    path == "/api/me"
        || path == "/api/deployments"
        || path.starts_with("/api/deployments/")
        || path == "/api/catalog/catalogs"
        || path == "/api/pipelines/validate"
}

/// A deploy principal's identity carries its stage's group (#57): the routes it may call —
/// `/api/pipelines/validate` above all — check the owner group against `identity.groups`, and
/// the token itself carries no group (it is a Keycloak service account, not a person).
/// `None` leaves the identity alone: no deploy client, no stage object, or a stage without a group.
fn with_deploy_group(mut identity: Identity, group: Option<String>) -> Identity {
    if let Some(group) = group {
        identity.groups = vec![group];
    }
    identity
}

/// The bearer token a request carries, when it carries one (`Authorization: Bearer`).
fn bearer_token(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// The request's bearer token when its unverified `iss` is the CI issuer (#1845): only
/// such a token is tried against the `DeployStage`s; any other one keeps the plain 401.
/// The issuer is the verifier's (`GITHUB_ACTIONS_ISSUER` in production), so the peek and
/// the verified check agree.
fn ci_token<'a>(headers: &'a HeaderMap, issuer: &str) -> Option<&'a str> {
    let token = bearer_token(headers)?;
    let claims = unverified_claims(token)?;
    (claims.get("iss").and_then(Value::as_str) == Some(issuer)).then_some(token)
}

/// The audience an agent pod's projected token carries: the constant `AGENT_TOKEN_AUDIENCE`
/// that #2481 adds to the operator's `agent_pod.rs` is `nova-agent`; Nova does not depend on
/// that crate yet, so the string is repeated here.
pub(crate) const AGENT_TOKEN_AUDIENCE: &str = "nova-agent";

/// The request's bearer token when its unverified `aud` names the agent audience: only such a
/// token is tried with TokenReview, so an ordinary bad token costs no API-server call. The
/// unverified read only picks the verifier; the TokenReview decides.
fn agent_token(headers: &HeaderMap) -> Option<&str> {
    let token = bearer_token(headers)?;
    let claims = unverified_claims(token)?;
    let aud = claims.get("aud")?;
    let named = |value: &Value, want: &str| value.as_str() == Some(want);
    let hit = match aud {
        Value::String(audience) => audience == AGENT_TOKEN_AUDIENCE,
        Value::Array(audiences) => audiences.iter().any(|a| named(a, AGENT_TOKEN_AUDIENCE)),
        _ => false,
    };
    hit.then_some(token)
}

/// `route_layer` middleware for every protected `/api/*` route in `oidc` mode.
pub async fn require_auth(State(ctx): State<AuthContext>, req: Request, next: Next) -> Response {
    // A cookie-authenticated write must come from Nova's own origin. `SameSite=Lax` stops
    // cross-*site* requests, but every host under the same registrable domain is one site, and
    // a page on a sibling host (the notebook host, for example) could start a run with the
    // person's cookie. A bearer-token caller (CLI, MCP, CI) is not a browser and sends no
    // `Origin`; a browser write does, so its absence is not a refusal.
    if !matches!(
        *req.method(),
        axum::http::Method::GET | axum::http::Method::HEAD | axum::http::Method::OPTIONS
    ) && !req.headers().contains_key(header::AUTHORIZATION)
        && let Some(origin) = req.headers().get(header::ORIGIN)
        && origin.to_str().ok() != Some(ctx.auth.config.public_url.as_str())
    {
        warn!(
            target: "audit",
            method = %req.method(),
            path = %crate::audit::original_path(&req),
            "refused: cross-origin request"
        );
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "forbidden",
                "detail": "cross-origin request refused",
            })),
        )
            .into_response();
    }
    let authenticated = match ctx.auth.authenticate(req.headers()).await {
        Ok(pair) => Ok(pair),
        // A GitHub token is not a token of Nova's own IdP (#1845): it is verified against
        // the `DeployStage`s the cluster holds, never against the session or the cookie.
        Err(e)
            if matches!(
                &e,
                AuthError::Unauthenticated | AuthError::InvalidToken(_) | AuthError::UnknownKey
            ) =>
        {
            match ci_token(req.headers(), ctx.auth.ci.issuer.as_str()) {
                Some(token) => match crate::deployments::deploy_stages(ctx.app.as_ref()).await {
                    Ok(stages) => ctx.auth.authenticate_ci(token, &stages).await,
                    Err(message) => {
                        warn!(target: "audit", %message, "the deploy stages could not be read; refusing the CI token");
                        Err(e)
                    }
                },
                // An agent pod's token is not a token of Nova's own IdP either (#2384): the
                // API server verifies it, the `AgentPod` names its person, and the request
                // acts as that person. `authenticate` answers a principal *and* the `/api/me`
                // facts; an agent has no session of its own to end, exactly like a bearer call.
                None => match agent_token(req.headers()) {
                    Some(token) => ctx
                        .auth
                        .authenticate_agent_pod(token, ctx.app.as_ref())
                        .await
                        .map(|principal| {
                            let facts = ctx.auth.me_facts(&principal.identity, None);
                            (principal, facts)
                        }),
                    None => Err(e),
                },
            }
        }
        // An identity provider that is down must not lock out the agent pods: the API server
        // verifies their token, not the IdP. A failed agent check keeps the IdP's own 503.
        Err(e) if matches!(&e, AuthError::ProviderUnavailable(_)) => {
            match agent_token(req.headers()) {
                Some(token) => ctx
                    .auth
                    .authenticate_agent_pod(token, ctx.app.as_ref())
                    .await
                    .map(|principal| {
                        let facts = ctx.auth.me_facts(&principal.identity, None);
                        (principal, facts)
                    })
                    .map_err(|_| e),
                None => Err(e),
            }
        }
        // Misconfigured, Internal and Forbidden keep their own status: no token is tried for them.
        Err(e) => Err(e),
    };
    match authenticated {
        Ok((principal, facts)) => admission(ctx, req, next, principal, facts).await,
        Err(e) => {
            if matches!(e, AuthError::Unauthenticated) {
                if !matches!(
                    *req.method(),
                    axum::http::Method::GET
                        | axum::http::Method::HEAD
                        | axum::http::Method::OPTIONS
                ) {
                    tracing::warn!(
                        target: "audit",
                        method = %req.method(),
                        path = %crate::audit::original_path(&req),
                        "refused: not signed in"
                    );
                }
            } else {
                warn!(reason = %e, path = %crate::audit::original_path(&req), "rejected API request");
            }
            e.into_response()
        }
    }
}

/// The one place an authenticated principal enters a request: the deploy rules, the
/// stage's group, the extensions and the directory touch are the same whether the token
/// came from Nova's IdP or from a CI job (#57, #1845).
async fn admission(
    ctx: AuthContext,
    mut req: Request,
    next: Next,
    mut principal: Principal,
    facts: MeFacts,
) -> Response {
    // A deploy principal (#57) holds a token for its stage and nothing else: it may
    // plan, record and read deployments, and confirm its sign-in, no more.
    if let Some(stage) = deploy_stage(principal.client_id.as_deref())
        && !deploy_route(&crate::audit::original_path(&req))
    {
        warn!(
            target: "audit",
            stage = stage,
            path = %crate::audit::original_path(&req),
            "refused: a deploy principal outside the deployment routes"
        );
        let detail =
            format!("a deploy principal may only plan and record deployments (stage `{stage}`)");
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "forbidden",
                "detail": detail,
            })),
        )
            .into_response();
    }
    // A deploy principal's token carries no group (#57); its stage names the one it acts for,
    // and `/api/pipelines/validate` checks the owner group against it.
    if let Some(stage) = deploy_stage(principal.client_id.as_deref()) {
        let group = match crate::deployments::stage_owner_group(ctx.app.as_ref(), stage).await {
            Ok(group) => group,
            Err(message) => {
                warn!(target: "audit", stage, %message, "the deploy stage's group could not be read; the principal acts with the groups the token carries");
                None
            }
        };
        principal.identity = with_deploy_group(principal.identity, group);
    }
    // An agent pod (#2873) acts as its person but is not the person: it reads, and it runs the
    // harness's own three operations. A change goes through a proposal the person approves.
    if principal.via == "agent"
        && let Err(detail) =
            crate::agent_routes::agent_may_call(req.method(), &crate::audit::original_path(&req))
    {
        warn!(
            target: "audit",
            sub = %principal.identity.sub,
            path = %crate::audit::original_path(&req),
            "refused: an agent pod outside its routes"
        );
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "forbidden",
                "detail": detail,
            })),
        )
            .into_response();
    }
    // The directory is best effort and must not add latency to the request: the
    // token's identity is copied into a task and the request goes on.
    let identity = principal.identity.clone();
    req.extensions_mut().insert(principal);
    req.extensions_mut().insert(facts);
    let app = ctx.app.clone();
    tokio::spawn(async move {
        crate::people::touch(&app, &identity).await;
    });
    next.run(req).await
}

/// Admin-only routes (`/api/apps`, `/api/workloads`, engine details).
///
/// The operator surface is not data-engineering work, and an analyst has no business
/// reading the service inventory or the workload list — so this is enforced here, on the
/// way in, and not only by hiding navigation in the SPA. The decision itself is the same
/// one `/api/me` reports (`is_admin`), so the UI and the API cannot drift apart.
///
/// Only mounted in `oidc` mode: in `dev` there is no IdP and the single user is the
/// operator, which is what CI and `make demo` depend on.
pub async fn require_admin(req: Request, next: Next) -> Response {
    // `require_auth` inserts a `Principal` (identity + how it arrived), not the bare
    // `Identity` — reading the wrong type silently refuses everyone, which is exactly
    // what happened the first time this shipped.
    let principal = req.extensions().get::<Principal>().cloned();
    if principal
        .as_ref()
        .map(|p| p.identity.is_admin)
        .unwrap_or(false)
    {
        return next.run(req).await;
    }
    // The audit layer sits inside this one, so a refusal is recorded here — with the
    // actor when we know it, which is the case that matters.
    match &principal {
        Some(p) => warn!(
            target: "audit",
            actor = %p.identity.display_name,
            sub = %p.identity.sub,
            via = p.via,
            path = %crate::audit::original_path(&req),
            "refused: not an administrator"
        ),
        None => {
            warn!(target: "audit", path = %crate::audit::original_path(&req), "refused: no principal")
        }
    }
    AuthError::Forbidden.into_response()
}

// ---------------------------------------------------------------------------
// Handlers
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct LoginParams {
    return_to: Option<String>,
    login_hint: Option<String>,
}

#[derive(Deserialize)]
pub struct CallbackParams {
    code: Option<String>,
    state: Option<String>,
    error: Option<String>,
}

/// The token endpoint's answer. No `Debug`: it holds tokens.
#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    id_token: Option<String>,
    refresh_token: Option<String>,
    /// Seconds until `access_token` expires; `Value` because RFC 6749 says a number and
    /// the wild sends strings (see `expires_in_secs`).
    #[serde(default)]
    expires_in: Option<Value>,
}

fn no_store<R: IntoResponse>(r: R) -> Response {
    let mut resp = r.into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// Plain-text failure page. The reason is ours (or a sanitized IdP error code), never
/// IdP-provided free text and never a token.
fn login_failed(reason: &str) -> Response {
    warn!(reason = %reason, "sign-in failed");
    no_store((
        StatusCode::UNAUTHORIZED,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        format!("Sign-in failed: {reason}.\n\nTry again: /api/auth/login\n"),
    ))
}

/// The RFC 6749 `error` code, cut to a safe alphabet (`invalid_client`,
/// `invalid_grant`): never the endpoint's message, which can echo anything.
pub(crate) fn sanitize_code(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(64)
        .collect()
}

/// The OIDC `login_hint` we pass on: a sign-in name of 1–64 characters from
/// `[A-Za-z0-9._@-]`. Anything else is dropped silently (never echoed).
pub(crate) fn safe_login_hint(raw: Option<&str>) -> Option<&str> {
    let s = raw?.trim();
    let ok = (1..=64).contains(&s.len())
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '@' | '-'));
    ok.then_some(s)
}

async fn login(
    State(auth): State<Arc<AuthState>>,
    Query(q): Query<LoginParams>,
    headers: HeaderMap,
) -> Response {
    let disc = match auth.provider.discovery().await {
        Ok(d) => d,
        Err(e) => {
            warn!(reason = %e, "sign-in unavailable");
            return no_store(e);
        }
    };
    let (state, nonce, verifier) = match (random_token(32), random_token(32), random_token(48)) {
        (Ok(a), Ok(b), Ok(c)) => (a, b, c),
        _ => return no_store(AuthError::Internal("no randomness")),
    };
    let mut url = match Url::parse(&disc.authorization_endpoint) {
        Ok(u) => u,
        Err(_) => return no_store(AuthError::Misconfigured("authorization_endpoint".into())),
    };
    url.query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &auth.config.client_id)
        .append_pair("redirect_uri", &auth.config.redirect_uri())
        .append_pair("scope", &auth.config.scopes)
        .append_pair("state", &state)
        .append_pair("nonce", &nonce)
        .append_pair("code_challenge", &pkce_challenge(&verifier))
        .append_pair("code_challenge_method", "S256");

    if let Some(hint) = safe_login_hint(q.login_hint.as_deref()) {
        url.query_pairs_mut().append_pair("login_hint", hint);
    }

    if let Err(e) = auth.pending.insert(
        state.clone(),
        PendingLogin {
            verifier: Secret::new(verifier),
            nonce,
            return_to: safe_return_to(q.return_to.as_deref()),
            created: Instant::now(),
        },
    ) {
        return no_store(e);
    }
    // Bind the flow to this browser: the callback must present the same `state`.
    let jar = auth
        .jar(&headers)
        .add(auth.cookie(LOGIN_COOKIE, state, LOGIN_COOKIE_PATH));
    no_store((jar, Redirect::to(url.as_str())))
}

/// POST the token endpoint with this client's credentials attached. One place, so the
/// code exchange and the refresh cannot drift apart on how the client authenticates
/// (`client_secret_post`, or HTTP Basic when the IdP does not offer it).
///
/// The failure is a reason safe to log: the IdP's error *code* only, never its body and
/// never a token.
async fn token_request(
    auth: &AuthState,
    disc: &Discovery,
    mut form: Vec<(&str, &str)>,
) -> Result<TokenResponse, String> {
    let mut req = auth.provider.http.post(&disc.token_endpoint);
    if disc.use_secret_post() {
        form.push(("client_id", &auth.config.client_id));
        form.push(("client_secret", auth.config.client_secret.expose()));
    } else {
        // RFC 6749 §2.3.1: form-encode id and secret before Basic.
        let enc = |s: &str| url::form_urlencoded::byte_serialize(s.as_bytes()).collect::<String>();
        req = req.basic_auth(
            enc(&auth.config.client_id),
            Some(enc(auth.config.client_secret.expose())),
        );
    }
    let resp = req
        .form(&form)
        .timeout(Duration::from_secs(15))
        .send()
        .await
        .map_err(|_| "the identity provider's token endpoint could not be reached".to_string())?;
    let status = resp.status();
    if !status.is_success() {
        // Only the RFC 6749 error code is surfaced — never the body.
        let code = resp
            .json::<Value>()
            .await
            .ok()
            .and_then(|v| v.get("error").and_then(Value::as_str).map(sanitize_code))
            .unwrap_or_default();
        return Err(format!("the token endpoint returned {status} {code}"));
    }
    resp.json::<TokenResponse>()
        .await
        .map_err(|_| "the token endpoint answered with an unexpected body".to_string())
}

async fn exchange_code(
    auth: &AuthState,
    disc: &Discovery,
    code: &str,
    verifier: &Secret,
) -> Result<TokenResponse, String> {
    let redirect_uri = auth.config.redirect_uri();
    token_request(
        auth,
        disc,
        vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri.as_str()),
            ("code_verifier", verifier.expose()),
        ],
    )
    .await
}

async fn callback(
    State(auth): State<Arc<AuthState>>,
    Query(q): Query<CallbackParams>,
    headers: HeaderMap,
) -> Response {
    if let Some(err) = q.error.as_deref() {
        return login_failed(&format!(
            "the identity provider refused the sign-in ({})",
            sanitize_code(err)
        ));
    }
    let (Some(code), Some(state)) = (q.code.as_deref(), q.state.as_deref()) else {
        return login_failed("missing code or state");
    };
    let jar = auth.jar(&headers);
    if jar
        .get(LOGIN_COOKIE)
        .map(|c| c.value().to_string())
        .as_deref()
        != Some(state)
    {
        return login_failed("state does not match this browser (start again from the login page)");
    }
    let Some(pending) = auth.pending.take(state) else {
        return login_failed("sign-in expired or already used");
    };
    let disc = match auth.provider.discovery().await {
        Ok(d) => d,
        Err(e) => return login_failed(&e.to_string()),
    };
    let tokens = match exchange_code(&auth, &disc, code, &pending.verifier).await {
        Ok(t) => t,
        Err(reason) => return login_failed(&reason),
    };
    let Some(id_token) = tokens.id_token.as_deref() else {
        return login_failed("the identity provider returned no ID token (is `openid` in scope?)");
    };
    let claims = match auth
        .provider
        .verify_id_token(id_token, &auth.config.client_id, Some(&pending.nonce))
        .await
    {
        Ok(c) => c,
        Err(e) => return login_failed(&format!("ID token rejected: {e}")),
    };
    let identity = match identity_from_claims(&claims, &auth.config.claims) {
        Ok(i) => i,
        Err(e) => return login_failed(&e.to_string()),
    };
    // A fresh session id on every login (no fixation); drop any previous session.
    if let Some(old) = jar.get(SESSION_COOKIE) {
        auth.sessions.remove(old.value());
    }
    let lifetime = access_token_lifetime(&tokens);
    let stored = TokenSet::from_response(tokens, None);
    info!(
        sub = %identity.sub,
        admin = identity.is_admin,
        token_ttl_secs = lifetime.as_secs(),
        "signed in"
    );
    let sid = match auth
        .sessions
        .insert(Credentials::new(identity, stored, lifetime))
    {
        Ok(s) => s,
        Err(e) => return no_store(e),
    };
    // Persist the new session so a rollout keeps this browser signed in. The row's
    // deadline is the session's own absolute deadline, never the token's.
    session_store::purge_expired(auth.db.as_ref(), unix_now() as i64).await;
    if let Some(session) = auth.sessions.find(&sid) {
        let expires_unix = session.expires_unix;
        let creds = session.credentials.lock().await;
        auth.persist_session(&sid, &creds, expires_unix).await;
    }
    let jar = jar
        .remove(AuthState::removal(LOGIN_COOKIE, LOGIN_COOKIE_PATH))
        .add(auth.cookie(SESSION_COOKIE, sid, "/"));
    no_store((jar, Redirect::to(&pending.return_to)))
}

/// Logout is local *and* at the IdP. A form POST (top-level navigation), answered
/// with 303 to the IdP's end-session endpoint. `id_token_hint` is deliberately not
/// sent — tokens never go into URLs — so `client_id` identifies us instead.
async fn logout(State(auth): State<Arc<AuthState>>, headers: HeaderMap) -> Response {
    if let Some(origin) = headers.get(header::ORIGIN)
        && origin.to_str().ok() != Some(auth.config.public_url.as_str())
    {
        return (StatusCode::FORBIDDEN, "cross-origin logout refused").into_response();
    }
    let jar = auth.jar(&headers);
    let sid = jar.get(SESSION_COOKIE).map(|c| c.value().to_string());
    let signed_out = sid.as_deref().and_then(|id| {
        let identity = auth
            .sessions
            .find(id)
            .and_then(|sess| sess.credentials.try_lock().ok().map(|c| c.identity.clone()));
        auth.sessions.remove(id);
        identity
    });
    if let Some(id) = sid.as_deref() {
        session_store::delete(auth.db.as_ref(), &session_store::id_hash(id)).await;
    }
    if let Some(id) = signed_out {
        tracing::info!(
            target: "audit",
            actor = %id.display_name,
            sub = %id.sub,
            method = "POST",
            path = "/api/auth/logout",
            "signed out"
        );
    }
    let jar = jar.remove(AuthState::removal(SESSION_COOKIE, "/"));
    let target = match auth.provider.discovery().await {
        Ok(d) => d
            .end_session_endpoint
            .as_deref()
            .and_then(|ep| Url::parse(ep).ok())
            .map(|mut u| {
                u.query_pairs_mut()
                    .append_pair("client_id", &auth.config.client_id)
                    .append_pair(
                        "post_logout_redirect_uri",
                        &format!("{}/", auth.config.public_url),
                    );
                u.to_string()
            })
            .unwrap_or_else(|| "/".into()),
        Err(e) => {
            warn!(reason = %e, "signed out locally only: identity provider unreachable");
            "/".into()
        }
    };
    no_store((jar, Redirect::to(&target)))
}

/// `GET /api/auth/config`: what a client needs to start a sign-in of its own.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AuthConfig {
    /// `oidc` (sign-in is required) or `dev` (Nova answers without one).
    pub mode: &'static str,
    /// The identity provider's realm address; `null` in `dev` mode.
    pub issuer: Option<String>,
    /// The public client a command line signs in with (device flow); `null` when none is set up.
    pub device_client_id: Option<String>,
}

/// How to sign in from a command line. Outside sign-in like the rest of `/api/auth/*`: it names
/// the identity provider and the public client, never a secret.
#[utoipa::path(
    get,
    operation_id = "auth_config",
    path = "/api/auth/config",
    tag = "public",
    description = "How to sign in from a command line: the identity provider's address and the public client for the device flow. It answers without sign-in and carries no secret.",
    responses(
        (status = 200, description = "The sign-in mode and, in `oidc` mode, the issuer and the device client", body = AuthConfig),
    )
)]
pub(crate) async fn config(State(auth): State<Arc<AuthState>>) -> Json<AuthConfig> {
    Json(AuthConfig {
        mode: "oidc",
        issuer: Some(auth.config.issuer.clone()),
        device_client_id: auth.config.device_client_id.clone(),
    })
}

/// `/api/auth/*` in `oidc` mode.
pub fn router<S: Clone + Send + Sync + 'static>(auth: Arc<AuthState>) -> Router<S> {
    Router::new()
        .route("/login", get(login))
        .route("/callback", get(callback))
        .route("/logout", post(logout))
        .route("/config", get(config))
        .with_state(auth)
}

/// `/api/auth/*` in `dev` mode: there is nobody to sign in, so both just go home.
pub fn dev_router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    async fn dev_login(Query(q): Query<LoginParams>) -> Redirect {
        Redirect::to(&safe_return_to(q.return_to.as_deref()))
    }
    Router::new()
        .route("/login", get(dev_login))
        .route("/logout", post(|| async { Redirect::to("/") }))
        .route(
            "/config",
            get(|| async {
                Json(AuthConfig {
                    mode: "dev",
                    issuer: None,
                    device_client_id: None,
                })
            }),
        )
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The `Authorization` header Nova should send upstream for this caller, if any.
///
/// One place, one rule: forward only when the platform asked for it *and* somebody is
/// signed in *and* holds a token. In `dev` mode there is no token to forward, which is
/// the honest answer — the catalog then sees Nova's service connection, as before.
pub fn upstream_authorization(forward: bool, caller: Option<&Principal>) -> Option<String> {
    if !forward {
        return None;
    }
    let token = caller?.access_token.as_ref()?;
    Some(format!("Bearer {}", token.expose()))
}

#[cfg(test)]
#[path = "auth_tests.rs"]
mod tests;
