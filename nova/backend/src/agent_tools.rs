//! Platform-wide Agent tool policy (stardelt/stardelt#4139, slice 1 of #4137).
//!
//! One row in `agent_tool_policy` names which managed MCP tools are disabled and how
//! `web_fetch` may reach the network. The row is a singleton (`id = 1`); before an
//! administrator saves one, the built-in defaults apply.
//!
//! `GET /api/admin/agent-tools` lists every managed MCP tool with its class and whether
//! the active policy enables it. `PUT /api/admin/agent-tools` replaces the disabled tool
//! list and the `web_fetch` policy. Both are administrator-only and answer `503` without a
//! state store, `Cache-Control: no-store` on `200`, and `{"error": "…"}` on `400`/`500`.
//!
//! `load_policy` is what the MCP endpoint, Nova's Agent loop and `harness_config` call on
//! every request. A missing database or row is the built-in default; a failed read fails
//! closed for the external network (`web_fetch.mode = off`).

use std::collections::HashSet;
use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::State,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;
use utoipa::ToSchema;

use crate::AppState;
use crate::api_json::ApiJson;
use crate::auth::Principal;
use crate::error::Fail;
use crate::saved_queries::{store_failed, unavailable};

/// Tools that are required at `stardelt agent` startup and therefore cannot be disabled.
pub(crate) const LOCKED_TOOLS: &[&str] = &["harness_config"];

/// How many `web_fetch` domains an administrator may allow at once.
pub(crate) const MAX_DOMAINS: usize = 200;

/// The built-in allowlist before an administrator saves a policy (and in the migration).
pub(crate) const DEFAULT_DOMAINS: &[&str] = &[
    "stardelt.io",
    "docs.python.org",
    "pypi.org",
    "trino.io",
    "iceberg.apache.org",
    "github.com",
    "raw.githubusercontent.com",
    "kaggle.com",
];

/// Hostname claims that resolve only inside a cluster or private network and must never be
/// on the external `web_fetch` allowlist.
const INTERNAL_SUFFIXES: &[&str] = &[".local", ".internal", ".svc", ".cluster.local"];

/// How `web_fetch` may reach the network.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WebFetchMode {
    /// External web access is disabled completely.
    Off,
    /// Only hostnames on the allowlist may be fetched.
    Allowlist,
    /// Any public HTTPS hostname may be fetched.
    PublicHttps,
}

impl WebFetchMode {
    /// The value stored in `agent_tool_policy.web_fetch_mode`.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Allowlist => "allowlist",
            Self::PublicHttps => "public_https",
        }
    }

    /// A stored mode; anything unrecognised fails closed to [`WebFetchMode::Off`].
    fn from_db(value: &str) -> Self {
        match value {
            "allowlist" => Self::Allowlist,
            "public_https" => Self::PublicHttps,
            _ => Self::Off,
        }
    }
}

/// The `web_fetch` half of the policy: the mode and the hostname allowlist.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WebFetchPolicy {
    pub mode: WebFetchMode,
    /// Bare lowercase hostnames, deduplicated, in the order the administrator gave them.
    pub domains: Vec<String>,
}

/// The policy in force for every managed Agent tool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentToolPolicy {
    /// Tool names an administrator disabled; locked tools are refused at save time.
    pub disabled_tools: Vec<String>,
    pub web_fetch: WebFetchPolicy,
}

impl Default for AgentToolPolicy {
    fn default() -> Self {
        Self {
            disabled_tools: Vec::new(),
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Allowlist,
                domains: DEFAULT_DOMAINS.iter().map(|d| (*d).to_string()).collect(),
            },
        }
    }
}

impl AgentToolPolicy {
    /// Whether `name` may be used under this policy. Locked tools are always enabled;
    /// `web_fetch` is disabled while its mode is `off`; every other tool follows
    /// `disabled_tools`.
    pub(crate) fn is_tool_enabled(&self, name: &str) -> bool {
        if LOCKED_TOOLS.contains(&name) {
            return true;
        }
        if name == "web_fetch" && self.web_fetch.mode == WebFetchMode::Off {
            return false;
        }
        !self.disabled_tools.iter().any(|disabled| disabled == name)
    }
}

/// One managed MCP tool as the administrator's page shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentToolEntry {
    pub name: String,
    /// The tool's class (`read`, `metadata`, `data`, `destructive` or `execute`).
    pub class: String,
    pub description: String,
    /// Whether the active policy lets the tool run.
    pub enabled: bool,
    /// Locked tools (`harness_config`) cannot be disabled.
    pub locked: bool,
}

/// The answer of `GET` and `PUT /api/admin/agent-tools`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AgentToolsResponse {
    /// The active policy.
    pub policy: AgentToolPolicy,
    /// Every managed MCP tool, in the order `tools/list` publishes them.
    pub tools: Vec<AgentToolEntry>,
    /// The `sub` of the administrator who last saved the policy, or `null`.
    pub updated_by: Option<String>,
    /// When the policy was last saved, as Unix milliseconds, or `null`.
    pub updated_at: Option<i64>,
}

/// The body of `PUT /api/admin/agent-tools`: a full replacement of the policy.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAgentToolsRequest {
    pub disabled_tools: Vec<String>,
    pub web_fetch: WebFetchPolicy,
}

/// One stored row of `agent_tool_policy`.
struct PolicyRow {
    policy: AgentToolPolicy,
    updated_by: Option<String>,
    updated_at: i64,
}

const SELECT_ROW: &str = "SELECT disabled_tools, web_fetch_mode, web_fetch_domains, updated_by, \
     (extract(epoch FROM updated_at) * 1000)::bigint AS updated_at \
     FROM agent_tool_policy WHERE id = 1";

type RowTuple = (Vec<String>, String, Vec<String>, Option<String>, i64);

fn row_from_tuple(row: RowTuple) -> PolicyRow {
    let (disabled_tools, mode, domains, updated_by, updated_at) = row;
    PolicyRow {
        policy: AgentToolPolicy {
            disabled_tools,
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::from_db(&mode),
                domains,
            },
        },
        updated_by,
        updated_at,
    }
}

async fn read_row(pool: &PgPool) -> Result<Option<PolicyRow>, sqlx::Error> {
    let row = sqlx::query_as::<_, RowTuple>(SELECT_ROW)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(row_from_tuple))
}

/// The policy every managed Agent surface reads. Without a state store or a saved row the
/// built-in defaults apply. A read error is logged and fails closed for the external
/// network (`web_fetch.mode = off`), so a database outage can never widen access.
pub(crate) async fn load_policy(db: Option<&PgPool>) -> AgentToolPolicy {
    let Some(pool) = db else {
        return AgentToolPolicy::default();
    };
    match read_row(pool).await {
        Ok(Some(row)) => row.policy,
        Ok(None) => AgentToolPolicy::default(),
        Err(e) => {
            tracing::warn!(
                error = %e,
                "agent tool policy read failed; failing closed for external network"
            );
            AgentToolPolicy {
                disabled_tools: Vec::new(),
                web_fetch: WebFetchPolicy {
                    mode: WebFetchMode::Off,
                    domains: DEFAULT_DOMAINS.iter().map(|d| (*d).to_string()).collect(),
                },
            }
        }
    }
}

/// Normalize and validate one `web_fetch` domain: trim, lowercase, require a dotted RFC
/// 1123 hostname, reject schemes, paths, ports, wildcards, whitespace, IP literals and
/// internal names.
pub(crate) fn normalize_domain(raw: &str) -> Result<String, String> {
    let domain = raw.trim().to_ascii_lowercase();
    if domain.is_empty() {
        return Err("a domain must not be empty".into());
    }
    if domain.len() > 253 {
        return Err("a domain must be at most 253 characters".into());
    }
    if domain.contains("://")
        || domain.contains('/')
        || domain.contains(':')
        || domain.contains('*')
        || domain.chars().any(char::is_whitespace)
    {
        return Err("give a bare hostname without scheme, path, port or wildcard".into());
    }
    if domain == "localhost"
        || INTERNAL_SUFFIXES
            .iter()
            .any(|suffix| domain.ends_with(suffix))
    {
        return Err("internal hostnames are not allowed".into());
    }
    if !domain.contains('.') {
        return Err("a domain must contain a dot".into());
    }
    for label in domain.split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err("every label must be 1 to 63 characters".into());
        }
        if !label.chars().all(|c| c.is_ascii_alphanumeric() || c == '-') {
            return Err("a hostname may only contain letters, digits, '-' and '.'".into());
        }
        if label.starts_with('-') || label.ends_with('-') {
            return Err("a label must start and end with a letter or digit".into());
        }
    }
    if domain.parse::<std::net::Ipv4Addr>().is_ok()
        || domain
            .split('.')
            .all(|label| label.chars().all(|c| c.is_ascii_digit()))
    {
        return Err("IP addresses are not allowed".into());
    }
    Ok(domain)
}

fn bad_request(message: impl Into<String>) -> Fail {
    Fail::new(StatusCode::BAD_REQUEST, message)
}

/// Validate a `PUT` body against the managed tools and normalize its domains.
fn validate_update(
    request: &UpdateAgentToolsRequest,
    all: &Value,
) -> Result<AgentToolPolicy, Fail> {
    let known = all
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter_map(|tool| tool.get("name").and_then(Value::as_str))
        .collect::<Vec<_>>();

    let mut disabled_tools: Vec<String> = Vec::new();
    for raw in &request.disabled_tools {
        let name = raw.trim();
        if LOCKED_TOOLS.contains(&name) {
            return Err(bad_request(format!(
                "tool '{name}' is locked and cannot be disabled"
            )));
        }
        if !known.contains(&name) {
            return Err(bad_request(format!("unknown tool: {name}")));
        }
        if !disabled_tools.iter().any(|existing| existing == name) {
            disabled_tools.push(name.to_string());
        }
    }

    if request.web_fetch.domains.len() > MAX_DOMAINS {
        return Err(bad_request(format!(
            "at most {MAX_DOMAINS} web_fetch domains may be configured"
        )));
    }
    let mut domains: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for raw in &request.web_fetch.domains {
        let domain = normalize_domain(raw)
            .map_err(|reason| bad_request(format!("invalid web_fetch domain '{raw}': {reason}")))?;
        if seen.insert(domain.clone()) {
            domains.push(domain);
        }
    }

    Ok(AgentToolPolicy {
        disabled_tools,
        web_fetch: WebFetchPolicy {
            mode: request.web_fetch.mode,
            domains,
        },
    })
}

/// Every managed tool with its active status, in `tools/list` order.
fn tool_entries(policy: &AgentToolPolicy) -> Vec<AgentToolEntry> {
    let all = crate::mcp::all_tools();
    all.as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
        .iter()
        .filter_map(|tool| {
            let name = tool.get("name").and_then(Value::as_str)?;
            Some(AgentToolEntry {
                name: name.to_string(),
                class: crate::mcp::tool_class(name).to_string(),
                description: tool
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                enabled: policy.is_tool_enabled(name),
                locked: LOCKED_TOOLS.contains(&name),
            })
        })
        .collect()
}

fn no_store<T: serde::Serialize>(body: T) -> Response {
    (
        [(header::CACHE_CONTROL, HeaderValue::from_static("no-store"))],
        Json(body),
    )
        .into_response()
}

/// `GET /api/admin/agent-tools` — the active policy and every managed MCP tool.
#[utoipa::path(
    get,
    operation_id = "admin_agent_tools_get",
    path = "/api/admin/agent-tools",
    tag = "internal",
    description = "The platform-wide Agent tool policy: `policy` (`disabledTools` and `webFetch { mode, domains }`), every managed MCP tool with its class, description, whether the active policy enables it, and whether it is locked (`harness_config`), plus `updatedBy` and `updatedAt` (Unix milliseconds). Administrator-only; a non-administrator answers 403 `this view is for platform administrators`. Before an administrator saves a policy the built-in defaults apply: no tool disabled, `webFetch.mode` `allowlist` with the default domains. Without a state store the answer is 503. Answers `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The active policy and the managed tools", body = AgentToolsResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller is not a platform administrator", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn get(State(state): State<Arc<AppState>>) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    match read_row(pool).await {
        Ok(row) => {
            let (policy, updated_by, updated_at) = match row {
                Some(row) => (row.policy, row.updated_by, Some(row.updated_at)),
                None => (AgentToolPolicy::default(), None, None),
            };
            let tools = tool_entries(&policy);
            no_store(AgentToolsResponse {
                policy,
                tools,
                updated_by,
                updated_at,
            })
        }
        Err(e) => store_failed(e),
    }
}

/// `PUT /api/admin/agent-tools` — replace the platform-wide Agent tool policy.
#[utoipa::path(
    put,
    operation_id = "admin_agent_tools_put",
    path = "/api/admin/agent-tools",
    tag = "internal",
    description = "Replace the platform-wide Agent tool policy: `disabledTools` (known tool names, never a locked tool such as `harness_config`) and `webFetch { mode, domains }` (`off`, `allowlist` or `public_https`; at most 200 domains, each a bare hostname with a dot after trimming and lowercasing, valid RFC 1123 labels, no scheme, path, port, wildcard or whitespace, not an IP literal and not an internal name such as `localhost`, `.local`, `.internal`, `.svc` or `.cluster.local`; duplicates are removed). Administrator-only; a non-administrator answers 403 `this view is for platform administrators`. An unknown tool name, a locked tool, too many domains or an invalid domain is a 400. Without a state store the answer is 503. Answers the saved policy with `Cache-Control: no-store`, and writes one audit line.",
    request_body = UpdateAgentToolsRequest,
    responses(
        (status = 200, description = "The saved policy and the managed tools", body = AgentToolsResponse),
        (status = 400, description = "An unknown tool, a locked tool, too many domains or an invalid domain", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller is not a platform administrator", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn put(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    ApiJson(request): ApiJson<UpdateAgentToolsRequest>,
) -> Response {
    let Some(pool) = state.db.as_ref() else {
        return unavailable();
    };
    let all = crate::mcp::all_tools();
    let policy = match validate_update(&request, &all) {
        Ok(policy) => policy,
        Err(fail) => return fail.into_response(),
    };
    let who = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));
    let saved = sqlx::query_as::<_, RowTuple>(
        "INSERT INTO agent_tool_policy \
             (id, disabled_tools, web_fetch_mode, web_fetch_domains, updated_by, updated_at) \
         VALUES (1, $1, $2, $3, $4, now()) \
         ON CONFLICT (id) DO UPDATE SET \
             disabled_tools = EXCLUDED.disabled_tools, \
             web_fetch_mode = EXCLUDED.web_fetch_mode, \
             web_fetch_domains = EXCLUDED.web_fetch_domains, \
             updated_by = EXCLUDED.updated_by, \
             updated_at = now() \
         RETURNING disabled_tools, web_fetch_mode, web_fetch_domains, updated_by, \
             (extract(epoch FROM updated_at) * 1000)::bigint AS updated_at",
    )
    .bind(&policy.disabled_tools)
    .bind(policy.web_fetch.mode.as_str())
    .bind(&policy.web_fetch.domains)
    .bind(&who.sub)
    .fetch_one(pool)
    .await;
    match saved {
        Ok(row) => {
            let row = row_from_tuple(row);
            tracing::info!(
                target: "audit",
                action = "agent-tool-policy-updated",
                actor = %who.display_name,
                sub = %who.sub,
                disabled_tools = %row.policy.disabled_tools.join(","),
                web_fetch_mode = %row.policy.web_fetch.mode.as_str(),
                web_fetch_domains = %row.policy.web_fetch.domains.join(","),
                "agent tool policy updated"
            );
            let tools = tool_entries(&row.policy);
            no_store(AgentToolsResponse {
                policy: row.policy,
                tools,
                updated_by: row.updated_by,
                updated_at: Some(row.updated_at),
            })
        }
        Err(e) => store_failed(e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn all_tools() -> Value {
        json!([
            { "name": "catalog_list", "description": "Catalogs" },
            { "name": "sql_read", "description": "SQL" },
            { "name": "harness_config", "description": "Harness" }
        ])
    }

    #[test]
    fn domains_are_normalized_and_deduplicated() {
        let request = UpdateAgentToolsRequest {
            disabled_tools: vec![],
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Allowlist,
                domains: vec![
                    "  Example.COM ".into(),
                    "docs.python.org".into(),
                    "example.com".into(),
                ],
            },
        };
        let policy = validate_update(&request, &all_tools()).expect("valid");
        assert_eq!(
            policy.web_fetch.domains,
            vec!["example.com".to_string(), "docs.python.org".to_string()]
        );
    }

    #[test]
    fn invalid_domains_are_rejected() {
        for raw in [
            "",
            "   ",
            "no_dot",
            "localhost",
            "foo.local",
            "foo.internal",
            "foo.svc",
            "foo.cluster.local",
            "https://example.com",
            "example.com/path",
            "example.com:443",
            "*.example.com",
            "bad host.com",
            "127.0.0.1",
            "999.999.999.999",
            "-bad.example.com",
            "bad-.example.com",
            "a..example.com",
            "example.com.",
        ] {
            assert!(
                normalize_domain(raw).is_err(),
                "{raw:?} must be rejected as a web_fetch domain"
            );
        }
        for raw in ["example.com", "a-b.example.co.uk", "sub.domain.io"] {
            assert_eq!(normalize_domain(raw).as_deref(), Ok(raw));
        }
    }

    #[test]
    fn more_than_the_domain_limit_is_rejected() {
        let domains = (0..=MAX_DOMAINS)
            .map(|i| format!("host{i}.example.com"))
            .collect();
        let request = UpdateAgentToolsRequest {
            disabled_tools: vec![],
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Allowlist,
                domains,
            },
        };
        let fail = validate_update(&request, &all_tools()).expect_err("too many domains");
        assert_eq!(fail.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn locked_and_unknown_tools_are_rejected() {
        let locked = UpdateAgentToolsRequest {
            disabled_tools: vec!["harness_config".into()],
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Allowlist,
                domains: vec![],
            },
        };
        let fail = validate_update(&locked, &all_tools()).expect_err("locked tool");
        assert_eq!(fail.status(), StatusCode::BAD_REQUEST);
        assert!(
            fail.message().contains("harness_config"),
            "{}",
            fail.message()
        );

        let unknown = UpdateAgentToolsRequest {
            disabled_tools: vec!["does_not_exist".into()],
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Allowlist,
                domains: vec![],
            },
        };
        let fail = validate_update(&unknown, &all_tools()).expect_err("unknown tool");
        assert_eq!(fail.status(), StatusCode::BAD_REQUEST);
        assert!(
            fail.message().contains("unknown tool"),
            "{}",
            fail.message()
        );
    }

    #[test]
    fn known_tools_can_be_disabled_and_are_deduplicated() {
        let request = UpdateAgentToolsRequest {
            disabled_tools: vec!["catalog_list".into(), "catalog_list".into()],
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::PublicHttps,
                domains: vec![],
            },
        };
        let policy = validate_update(&request, &all_tools()).expect("valid");
        assert_eq!(policy.disabled_tools, vec!["catalog_list".to_string()]);
        assert!(!policy.is_tool_enabled("catalog_list"));
        assert!(policy.is_tool_enabled("sql_read"));
    }

    #[test]
    fn locked_tools_stay_enabled_and_web_fetch_follows_its_mode() {
        let policy = AgentToolPolicy {
            disabled_tools: vec!["harness_config".into()],
            ..Default::default()
        };
        assert!(
            policy.is_tool_enabled("harness_config"),
            "the locked tool stays enabled even if a stored row names it"
        );

        let off = AgentToolPolicy {
            web_fetch: WebFetchPolicy {
                mode: WebFetchMode::Off,
                ..AgentToolPolicy::default().web_fetch
            },
            ..Default::default()
        };
        assert!(!off.is_tool_enabled("web_fetch"));
        assert!(off.is_tool_enabled("catalog_list"));

        let disabled = AgentToolPolicy {
            disabled_tools: vec!["web_fetch".into()],
            ..Default::default()
        };
        assert!(!disabled.is_tool_enabled("web_fetch"));

        let allow = AgentToolPolicy::default();
        assert!(allow.is_tool_enabled("web_fetch"));
        assert!(allow.is_tool_enabled("catalog_list"));
    }

    #[tokio::test]
    async fn load_policy_without_a_database_returns_the_defaults() {
        let policy = load_policy(None).await;
        assert_eq!(policy, AgentToolPolicy::default());
        assert_eq!(policy.web_fetch.mode, WebFetchMode::Allowlist);
        assert_eq!(policy.web_fetch.domains.len(), DEFAULT_DOMAINS.len());
        assert!(policy.disabled_tools.is_empty());
    }

    #[tokio::test]
    async fn load_policy_fails_closed_on_a_database_error() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(100))
            .connect_lazy("postgres://127.0.0.1:1/none")
            .expect("a lazy pool");
        let policy = load_policy(Some(&pool)).await;
        assert_eq!(policy.web_fetch.mode, WebFetchMode::Off);
        assert!(!policy.is_tool_enabled("web_fetch"));
        assert!(policy.is_tool_enabled("harness_config"));
    }

    #[test]
    fn web_fetch_mode_round_trips_its_stored_value() {
        for mode in [
            WebFetchMode::Off,
            WebFetchMode::Allowlist,
            WebFetchMode::PublicHttps,
        ] {
            assert_eq!(WebFetchMode::from_db(mode.as_str()), mode);
        }
        assert_eq!(WebFetchMode::from_db("bogus"), WebFetchMode::Off);
    }
}
