//! stardelt Nova — HTTP backend for the unified UI.
//!
//! Endpoints:
//!   GET  /api/me                            — current user and auth mode
//!   GET  /api/health                        — backend liveness + state-store status
//!   GET  /api/openapi.json                  — the public API description (unauthenticated, no data)
//!   GET  /api/auth/login                    — start OIDC sign-in (oidc mode; ?return_to=, ?login_hint=)
//!   GET  /api/auth/callback                 — OIDC redirect target (oidc mode)
//!   POST /api/auth/logout                   — sign out locally and at the IdP
//!   GET  /api/trino/cluster                 — Trino /v1/info
//!   GET  /api/catalog/warehouse             — resolved warehouse id+name
//!   GET  /api/warehouses                    — the SQL compute classes, which the caller uses
//!   GET  /api/catalog/catalogs              — the catalogs the caller may browse
//!   GET  /api/catalog/metrics               — schemas, tables, rows, bytes, last change per catalog
//!   GET  /api/catalog/namespaces            — list namespaces
//!   POST /api/catalog/namespaces            — create a schema
//!   GET  /api/catalog/namespaces/:ns/tables — list tables
//!   GET  /api/catalog/search?q=             — find tables by name
//!   GET  /api/catalog/tables/:ns/:tbl       — table metadata
//!   GET/PUT /api/catalog/tables/:ns/:tbl/documentation — descriptions, tags, owner, domain
//!   PUT  /api/catalog/tables/:ns/:tbl/columns/:column/description — one column's description
//!   GET  /api/catalog/tables/:ns/:tbl/history — last 100 snapshots
//!   POST /api/catalog/tables/:ns/:tbl/rollback — roll back to a snapshot
//!   POST /api/query                         — run SQL
//!   POST /api/statements                    — submit a statement; GET/DELETE /api/statements/:id poll and cancel it
//!   GET  /api/jobs                          — recent activity
//!   GET  /api/saved-queries                 — the caller's saved queries (state store)
//!   POST /api/saved-queries                 — save one: {title, sql, warehouse?}
//!   DELETE /api/saved-queries/:id           — delete one of the caller's own
//!   GET  /api/settings                      — the caller's settings as one JSON object (state store)
//!   PUT  /api/settings/:key                 — set one (body = the JSON value)
//!   DELETE /api/settings/:key               — remove one
//!   GET  /api/apps                          — installed apps, reachable URLs, live images
//!   GET  /api/apps/:id                      — one app: workloads, facts, deep links
//!   GET  /api/workloads                     — workloads in Nova's namespace + their images
//!   GET  /api/admin/catalogs                — every catalog and its grants, administrators only
//!   PUT  /api/admin/catalogs/:name/access   — change owner, managed access and grants (administrators only)
//!   GET  /api/connections                   — the caller's connections (needs the secret store)
//!   POST /api/connections                   — create one: values go to the store, never back
//!   PUT  /api/connections/{scope}/…/secret  — rotate fields
//!   DELETE /api/connections/{scope}/…       — delete one
//!   GET  /api/pipelines                     — the caller's pipelines, with state and last run
//!   GET  /api/runs                          — every run of the caller's pipelines, newest first
//!   GET  /api/pipelines/{ns}/{name}         — one pipeline: latest runs, params, options
//!   GET  /api/streams                      — the caller's StreamApps, with phase and last error
//!   PATCH /api/streams/{namespace}/{name}  — stop or resume one stream
//!   POST /api/streams/validate             — check a stream write without writing it
//!   PUT  /api/streams/{namespace}/{name}   — create or update one stream
//!   GET  /api/compute                      — the Spark clusters the caller may use
//!   POST /api/compute/{name}/start         — start one: `spec.state: Running`
//!   POST /api/compute/{name}/stop          — stop one: `spec.state: Stopped`
//!   GET  /api/workspace                    — the caller's own JupyterHub server: state, times
//!   POST /api/workspace/start              — spawn it (JupyterHub service token)
//!   POST /api/workspace/stop               — stop it
//!   PUT  /api/admin/compute/{name}  — create or replace a SparkCluster (admin)
//!   DELETE /api/admin/compute/{name}  — delete one (admin)
//!   POST /api/pipelines/check               — what the engine says about a statement (EXPLAIN)
//!   POST /api/pipelines/preview-schedule    — the next fire times of a cron in its zone
//!   GET  /api/pipelines/{ns}/{name}/runs/{run_id} — one run with its tasks
//!   GET  /api/pipelines/…/tasks/{task_id}/logs — one task's log (paged)
//!   GET  /api/service-principals            — the caller's groups' service principals
//!   POST /api/ingest/upload                 — load CSV/JSON into a table
//!   POST /api/transfer                      — copy table → table
//!   PUT  /api/notebooks/{group}/{name}      — publish a notebook (outputs stripped)
//!   GET  /api/notebooks                     — the caller's groups' notebooks
//!   GET  /api/notebooks/{group}/{name}/versions — one notebook's versions
//!   GET  /api/notebooks/{group}/{name}/parameters — one version's parameters (Schedule, #237)
//!   GET  /api/notebooks/{group}/{name}/content  — one version's stored bytes (preview, #684)
//!
//! Outside `/api` (the hosted MCP endpoint, `mcp.rs`, `NOVA_MCP_ENABLED`):
//!   GET  /.well-known/oauth-protected-resource      — the MCP resource metadata (RFC 9728)
//!   GET  /.well-known/oauth-protected-resource/mcp  — the same, for the `/mcp` path
//!   POST /mcp                                       — JSON-RPC: initialize, tools/list, tools/call
//!
//! `NOVA_AUTH_MODE=oidc` puts every `/api/*` route except `/api/health`,
//! `/api/auth/*`, the presigned volume route and `/api/delta-sharing/*` (recipient
//! bearer token) behind OIDC sign-in (see `auth.rs`); `dev` (default) has no login.
//! `NOVA_DATABASE_URL` (a PostgreSQL URL) switches on the state store (`db.rs`); unset,
//! Nova behaves as before and `/api/health` says `"db":"disabled"`.
//! `NOVA_QUERY_TIMEOUT_SECS` bounds how long `POST /api/query` waits for Trino
//! (default 300 s): a slower query is cancelled server-side and answered
//! `400 {"error":"query exceeded the Ns limit and was cancelled"}`.
//! `NOVA_AIRFLOW_URL`, `NOVA_AIRFLOW_USER` and `NOVA_AIRFLOW_PASSWORD` (all three or
//! none) switch on the Airflow client (`airflow.rs`) that the pipeline views use.
//! `NOVA_CATALOG_CLIENT_ID` and `NOVA_CATALOG_CLIENT_SECRET` (both or neither) make Nova
//! send its own service token on every Lakekeeper call (`catalog_token.rs`); the token
//! endpoint is `NOVA_CATALOG_TOKEN_URL` when it is set, otherwise the sign-in provider's
//! discovery `token_endpoint`. Unset (or no endpoint advertised), the catalog is called
//! without one.
//! `NOVA_S3_URL`, `NOVA_S3_ACCESS_KEY`, `NOVA_S3_SECRET_KEY` and
//! `NOVA_S3_NOTEBOOK_BUCKET` (all four or none) switch on published notebooks
//! (`notebooks.rs`); unset, the routes answer 503.
//! `NOVA_JUPYTERHUB_API_URL` and `NOVA_JUPYTERHUB_API_TOKEN` (both or neither) switch on
//! the caller's workspace view (`workspace.rs`); unset, `/api/workspace` answers
//! `{"state":"unavailable"}` with 200 so the Notebooks page still renders.

// `mcp::tools()` is one `json!` literal of every MCP tool; past 30 tools it exceeds rustc's
// default macro recursion limit of 128 (stardelt/stardelt#3161).
#![recursion_limit = "256"]

mod access_requests;
mod admin_catalogs;
mod agent_actions;
mod agent_evals;
mod agent_jobs;
mod agent_pods;
mod agent_prompt;
mod agent_routes;
mod agent_skills;
mod agent_tools;
mod airflow;
mod api_json;
mod apps;
mod ask;
mod ask_agent;
mod audit;
mod auth;
mod bundle_owner;
mod catalog;
mod catalog_doc_store;
mod catalog_docs;
mod catalog_metrics;
mod catalog_products;
mod catalog_search;
mod catalog_token;
mod cluster;
mod compute;
mod connection_routes;
mod connections;
mod data;
mod db;
mod destinations;
mod embed;
mod error;
mod evals;
mod jobs;
mod lineage_api;
mod lineage_event;
mod lineage_store;
mod mcp;
mod mcp_audit;
mod metric_definitions;
mod metrics;
mod migrations;
mod model_calls;
mod model_chat;
mod model_endpoints;
mod model_probe;
mod model_proxy;
mod model_usage;
mod notebooks;
mod openapi;
mod people;
mod pipeline_cron;
mod pipeline_notice;
mod pipeline_validate;
mod pipelines;
mod previews;
mod token_exchange;
// Wired into the collector and the API by the follow-up query-log tickets (stardelt-nova#116).
#[allow(dead_code)]
mod query_log;
// Maps the engine's event payloads to log records; wired up by the collector ticket.
mod deployments;
mod query_hints;
mod query_log_api;
mod query_log_collector;
#[allow(dead_code)]
mod query_log_event;
mod query_log_store;
mod rfc3339;
mod samples;
mod saved_queries;
mod seal;
mod secret_store;
mod session_store;
mod shared_accounts;
mod sharing;
mod sql_class;
mod stages;
mod statements;
mod streams;
mod superset;
#[allow(dead_code)] // called by the import route, #115 a/3b
mod superset_archive;
mod superset_person;
mod superset_spec;
mod trino;
mod update;
mod user_settings;
mod verified_queries;
mod version;
mod volume_files;
mod volume_move;
mod volumes;
mod warehouses;
mod web_fetch;
mod workspace;

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use axum::{
    Extension, Json, Router,
    extract::State,
    http::{HeaderValue, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use serde::Serialize;
use tower_http::{services::ServeDir, trace::TraceLayer};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;
use url::Url;

pub struct AppState {
    pub dev_user: String,
    /// `NOVA_AUTH_MODE` unset (`auth::AuthMode::Dev`): nobody signs in, so every caller is the
    /// administrator ([`auth::Identity::dev_admin`]) and there is no token for the secret
    /// store (#1621). `false` in tests unless a test is about dev mode.
    pub auth_dev: bool,
    /// `NOVA_DEFAULT_THEME`: the instance's theme, one of the four theme ids. It only shapes
    /// the served `index.html` (`<html data-theme>`); a person's stored choice still wins.
    pub default_theme: &'static str,
    pub trino_url: String,
    pub lakekeeper_url: String,
    /// Nova's own catalog sign-in (`catalog_token.rs`, stardelt-nova#222). `None` unless
    /// `NOVA_CATALOG_TOKEN_URL`, `NOVA_CATALOG_CLIENT_ID` and `NOVA_CATALOG_CLIENT_SECRET`
    /// are all set: Lakekeeper is then called exactly as before, without a token.
    pub catalog_token: Option<catalog_token::CatalogToken>,
    /// The engine token the MCP SQL tools run as (`token_exchange.rs`): the caller's MCP token
    /// exchanged for one with `aud: trino`, stardelt/stardelt#1455. Off only when
    /// `NOVA_MCP_EXCHANGE_AUDIENCE` is explicitly empty; `None` also without MCP or without
    /// sign-in. The exchange itself is resolved on the first tool call and never latched
    /// before it succeeds (#2620); while it cannot be built the caller's token is forwarded
    /// as before.
    pub exchange: Option<token_exchange::LazyExchange>,
    /// Superset and JupyterHub are embedded in Nova's own UI; Nova reads their
    /// headers (and probes them) where they actually run.
    pub superset_url: String,
    /// The Superset API base for dashboard bundles (#115): the public https URL when the
    /// platform has a base domain, because Superset's session cookie is `Secure` and the
    /// import slice needs a session. `superset_url` above stays the in-cluster probe and
    /// frame target.
    pub superset_api_url: String,
    /// Nova's Superset service user (`superset.rs`, #115). `None` unless
    /// `NOVA_SUPERSET_PASSWORD` is set: the export route then answers 503 and says so.
    pub superset: Option<superset::ServiceUser>,
    /// The caller's token exchanged for `aud: superset` (`superset_person.rs`, #3060/#3073):
    /// the routes under `/api/superset/` call Superset as the person with it. `None` without
    /// sign-in (dev mode); resolved on first use, like `exchange`.
    pub superset_exchange: Option<token_exchange::LazyExchange>,
    pub jupyterhub_url: String,
    pub warehouse_name: String,
    pub stage_name: Option<String>,
    pub stage_kind: &'static str,
    /// The peer stages `NOVA_PEER_STAGES` configures, for the stage comparison (`stages.rs`).
    pub stages: Vec<stages::Peer>,
    /// Lakekeeper warehouse ids by catalog name, filled from the warehouse list on the
    /// first miss (`catalog::warehouse_id_for`). One catalog is one warehouse
    /// (`design/multitenant-catalogs.md` §2); this replaces the single id Nova used to
    /// cache, so any catalog can be addressed, not just the configured default.
    pub catalog_ids: RwLock<HashMap<String, String>>,
    /// Which catalogs a person may browse, in the engine's answer, cached for 30 s per
    /// subject (`catalog::allowed_catalogs`). Nova is never the authority: it asks Trino
    /// with the caller's own token and only fails **before** the person tries.
    pub catalog_access: Mutex<HashMap<String, (std::time::Instant, BTreeSet<String>)>>,
    /// One per-subject async lock that coalesces concurrent `allowed_catalogs` cache
    /// misses, so a page load runs one `SHOW CATALOGS` per subject rather than one per
    /// request.
    pub catalog_access_inflight: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// What one catalog holds — schemas, tables, rows, bytes, newest commit — one entry per
    /// catalog, filled by the background refresher (`catalog_metrics.rs`, stardelt-nova#263)
    /// and read by every request. Caller independent: the numbers describe the catalog, the
    /// caller only decides which catalogs are listed.
    pub catalog_metrics: Mutex<HashMap<String, catalog_metrics::MetricsEntry>>,
    /// Catalogs a scan holds right now: one scan per catalog at a time, whether the
    /// refresher or a request's background scan started it (single-flight, #263).
    pub metrics_in_flight: Mutex<HashSet<String>>,
    /// One refresh round at a time: the five-minute loop and an administrator's Refresh
    /// never scan the warehouse together (#263).
    pub metrics_round: tokio::sync::Mutex<()>,
    /// When an administrator last asked for a refresh: at most one per minute (#263).
    pub metrics_refresh: Mutex<Option<std::time::Instant>>,
    /// Which medallion layer each catalog carries (a configured layer, catalog::configured_layers), from the
    /// `stardelt.io/layer` label on the `Catalog` resources and cached for 60 s
    /// (`catalog::catalog_layers`). Caller independent: a layer describes the catalog, the
    /// caller only decides which catalogs are listed.
    pub catalog_layers: Mutex<Option<(std::time::Instant, HashMap<String, String>)>>,
    /// `ServicePrincipal.status.subject -> spec.ownerGroup`, cached for 60 s
    /// (`query_log_api::principal_owners`). Caller independent: it only says which owner
    /// group a service principal belongs to; the caller's own groups decide visibility.
    pub principal_owners: Mutex<Option<(std::time::Instant, HashMap<String, String>)>>,
    pub http: reqwest::Client,
    /// The sign-in names `NOVA_SHARED_ACCOUNTS` lists: one account many visitors use (the
    /// public demo). `/api/me` says so and the account's saved queries, settings and
    /// query-log rows are removed nightly (`shared_accounts.rs`).
    pub shared_accounts: Vec<String>,
    /// Forward the caller's own token to Trino, when the platform has configured it to
    /// accept it (`NOVA_FORWARD_IDENTITY=1`). Off by default: sending a bearer to an engine
    /// that does not validate it buys nothing, and turning it on is a platform decision
    /// rather than a UI one. The catalog is not in this: Lakekeeper always sees Nova's own
    /// service token (`catalog_token.rs`), because per-user catalog rights do not exist yet.
    pub forward_identity: bool,
    /// Show the statement of somebody else's query with its string literals replaced by `'?'`
    /// (`NOVA_QUERY_LOG_REDACT_LITERALS=1`). Off by default; the owner always sees their own text.
    pub redact_query_log_literals: bool,
    /// The optional showback rate (`query_log_api.rs`): CPU time at a price, so the usage
    /// answer carries an estimate per row. Off by default; the estimate is never a bill.
    pub showback: Option<query_log_api::Showback>,
    /// The hosted MCP endpoint (`mcp.rs`, stardelt-nova#112). `None` unless
    /// `NOVA_MCP_ENABLED` is on: every MCP route then answers 404, never the SPA.
    pub mcp: Option<mcp::McpConfig>,
    /// The sign-in state (`auth.rs`), for the MCP endpoint's own bearer check. `None` in
    /// `dev` mode; MCP refuses to start without it (see `mcp::McpConfig::from_env`).
    pub auth: Option<Arc<auth::AuthState>>,
    /// The groups (`groups` claim) that may use Agent mode, from `NOVA_AGENT_WRITE_GROUPS`
    /// (comma separated, trimmed). Empty means everyone who may ask may also use Agent mode
    /// (stardelt/stardelt#2879).
    pub agent_write_groups: Vec<String>,
    pub jobs: Mutex<Vec<jobs::Job>>,
    /// Cluster client for the read-only workload view. `None` when Nova runs outside a
    /// cluster or lacks RBAC — the UI then simply omits images.
    pub kube: Option<kube::Client>,
    /// The pinned agent harness image the managed agent pods run (`agent_pods.rs`).
    /// `NOVA_AGENT_IMAGE`; `None` means the feature is off and every agent-pod route answers 503.
    pub agent_image: Option<String>,
    /// `NOVA_AGENT_DOOR_URL`: where a managed agent pod's door is, as a template whose
    /// `{name}` is the `AgentPod`'s name. Unset on a normal install, where the operator's
    /// `ClusterIP` Service gives the door `http://agent-<name>.<namespace>.svc.cluster.local:8080`;
    /// set it when that name is not yours (a service mesh, a fork), and by the tests.
    pub agent_door: Option<String>,
    pub workloads: cluster::WorkloadCache,
    /// The platform's secret store (`secret_store.rs`). `None` when `NOVA_SECRET_STORE_URL`
    /// is unset: the Connections API then answers 503 and says so, never panics. Its client
    /// is the shared upstream one, signed in per request with that caller's own token.
    pub store: Option<secret_store::StoreClient>,
    /// The Keycloak admin console for the configured realm, derived from
    /// `NOVA_OIDC_ISSUER` at startup. `None` in dev mode, for a non-Keycloak
    /// issuer, and for the master realm: Nova never links where it cannot manage
    /// users. The frontend only shows the link; the console enforces the roles.
    pub admin_console_url: Option<String>,
    /// The state store (`db.rs`). `None` when `NOVA_DATABASE_URL` is unset: every
    /// feature that needs it must answer 503 then, never panic.
    pub db: Option<sqlx::PgPool>,
    /// In-memory break-glass rate limit: at most five attempted reads per administrator in ten
    /// minutes. Refusals never reach it; only a restart forgets it.
    pub break_glass_reads: connection_routes::BreakGlassLimiter,
    /// In-memory run-start rate limit: at most ten started runs per user in a minute
    /// (stardelt-nova#196). Refusals before the limiter (unloaded, paused) never reach it;
    /// only a restart forgets it.
    pub run_starts: pipelines::RunStartsLimiter,
    /// In-memory create rate limit: at most ten scheduled pipelines per user in an hour
    /// (stardelt-nova#210). A refusal before the limiter (bad name, foreign group, missing
    /// principal, bad body, name taken) never consumes a slot; only a restart forgets it.
    pub pipeline_creates: pipelines::CreateLimiter,
    /// In-memory catalog-permission change limit: at most thirty changes per administrator in
    /// an hour (stardelt-nova#253). A refused body or a missing catalog never consumes a slot;
    /// only a restart forgets it.
    pub catalog_access_changes: admin_catalogs::AccessChangesLimiter,
    /// In-memory team-space limit: at most ten new team spaces per administrator in an hour
    /// (stardelt-nova#596). A refused body or a conflicting catalog never consumes a slot;
    /// only a restart forgets it.
    pub team_creates: admin_catalogs::TeamCreatesLimiter,
    /// Airflow's REST API (`airflow.rs`), for the pipeline views. `None` unless
    /// `NOVA_AIRFLOW_URL`, `NOVA_AIRFLOW_USER` and `NOVA_AIRFLOW_PASSWORD` are all set.
    /// Nova signs in as one service user (built-in role `User`) and decides itself who may
    /// see what: Airflow cannot scope that credential to owner groups.
    pub airflow: Option<airflow::AirflowClient>,
    /// The caller's own JupyterHub workspace (`workspace.rs`): the hub's API and Nova's
    /// service token. `None` unless `NOVA_JUPYTERHUB_API_URL` and
    /// `NOVA_JUPYTERHUB_API_TOKEN` are set — the workspace card then says `unavailable`.
    pub workspace: Option<workspace::WorkspaceConfig>,
    /// The versioned bucket published notebooks live in (`notebooks.rs`). `None` unless
    /// all four `NOVA_S3_*` variables are set: the notebook routes then answer 503 and
    /// say so, never panic.
    pub notebooks: Option<notebooks::NotebookStore>,
    /// The volume file gateway's managed store (stardelt/stardelt#92): `None` unless S3 is
    /// configured; managed volumes then answer 503, while external ones use their connection.
    pub volume_store: Option<volume_files::VolumeStore>,
    /// The HMAC key for volume presigned links. Always present, even when `volume_store` is
    /// `None`, so external volumes can issue links too; a restart forgets every link.
    pub volume_link_key: [u8; 32],
    /// The statements people submitted through `/api/statements` (`statements.rs`), in this
    /// process's memory: a restart forgets them, and one replica sees only its own.
    pub statements: statements::StatementStore,
    /// One edit lock per table (`"{ns}.{tbl}"`) for the documentation writes. In-process,
    /// so it serialises one Nova replica; more than one replica needs a database lock (a
    /// later ticket). Lakekeeper 0.12.2 deadlocks on concurrent commits to one table
    /// instead of answering 409, which is why this exists (stardelt-nova#189).
    pub table_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// When each subject was last written to the person directory (`people::touch`):
    /// at most one write per person per ten minutes. In-process, like the other rate
    /// limits; a restart writes once more per person.
    pub people_touched: people::TouchLimiter,
}

impl AppState {
    /// Whether this caller may use Agent mode (stardelt/stardelt#2879):
    /// `NOVA_AGENT_WRITE_GROUPS` is unset, or one of the caller's groups is in it. `None` is
    /// `dev` mode's administrator, who has no groups and is never refused.
    pub fn may_use_agent(&self, identity: Option<&auth::Identity>) -> bool {
        if self.agent_write_groups.is_empty() {
            return true;
        }
        match identity {
            None => true,
            Some(identity) => identity
                .groups
                .iter()
                .any(|group| self.agent_write_groups.contains(group)),
        }
    }
}

#[derive(Serialize, utoipa::ToSchema)]
struct Me {
    user: String,
    auth_mode: &'static str,
    /// This sign-in is shared by many people (the public demo); its data is reset nightly.
    shared_account: bool,
    warehouse: String,
    /// `None` in `dev` mode: there is no IdP, so no console.
    admin_console_url: Option<String>,
    stage_name: Option<String>,
    stage_kind: &'static str,
    /// The peer stages `NOVA_PEER_STAGES` configures, so the Deployments page can offer them.
    peers: Vec<stages::Peer>,
    /// May this caller use Agent mode? Always `true` in `dev` mode, whose administrator has
    /// no groups (stardelt/stardelt#2879).
    agent_writes: bool,
    /// Managed agent pods are configured (`NOVA_AGENT_IMAGE` is set); the browser skips its
    /// `agent-pods` polls when false.
    agent_pods: bool,
}

/// `/api/me` in `oidc` mode: claims, never tokens. Nova still talks to Trino and
/// Lakekeeper with its service connection, and says so (`identity_forwarding`).
#[derive(Serialize, utoipa::ToSchema)]
struct OidcMe<'a> {
    user: &'a str,
    auth_mode: &'static str,
    /// This sign-in is shared by many people (the public demo); its data is reset nightly.
    shared_account: bool,
    warehouse: &'a str,
    sub: &'a str,
    email: Option<&'a str>,
    name: Option<&'a str>,
    groups: &'a [String],
    roles: &'a [String],
    groups_overage: bool,
    is_admin: bool,
    via: &'static str,
    identity_forwarding: bool,
    /// Realm admin console derived from the issuer; `None` for non-Keycloak issuers and for a
    /// caller who is not an administrator.
    admin_console_url: Option<&'a str>,
    /// The configured value behind this caller's administrator decision: the group
    /// matched, or the role held (and the configured precedence for a member). `None`
    /// when neither is configured (#213), and for a caller who is not an administrator.
    admin_group: Option<&'a str>,
    /// `"group"` or `"role"`: which of the two `admin_group` is. `None` with it.
    admin_by: Option<&'static str>,
    /// Unix seconds at which the browser session can no longer be renewed and the
    /// person signs in again; `None` for an Authorization-header call, which has no
    /// session. Never the access token's own `exp`.
    session_expires_at: Option<u64>,
    stage_name: Option<&'a str>,
    stage_kind: &'static str,
    /// The peer stages `NOVA_PEER_STAGES` configures, so the Deployments page can offer them.
    peers: Vec<stages::Peer>,
    /// May this caller use Agent mode? `NOVA_AGENT_WRITE_GROUPS` is unset, or one of the
    /// caller's groups is in it (stardelt/stardelt#2879). The model endpoint's own
    /// `agentWrites` is a second, per-endpoint switch the UI reads from the endpoint row.
    agent_writes: bool,
    /// Managed agent pods are configured (`NOVA_AGENT_IMAGE` is set); the browser skips its
    /// `agent-pods` polls when false.
    agent_pods: bool,
}

#[utoipa::path(
    get,
    path = "/api/me",
    tag = "public",
    description = "The caller: static user in `dev` mode, verified claims (never tokens) in `oidc` mode. The `oidc` shape is the documented `OidcMe` superset of this one.",
    responses(
        (status = 200, description = "Current user, auth mode and warehouse", body = Me),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn me(
    State(s): State<Arc<AppState>>,
    principal: Option<Extension<auth::Principal>>,
    facts: Option<Extension<auth::MeFacts>>,
) -> Response {
    // The auth middleware only runs (and only inserts a principal) in oidc mode;
    // dev mode answers exactly as before.
    match principal {
        None => Json(Me {
            user: s.dev_user.clone(),
            auth_mode: "static-dev",
            shared_account: false,
            warehouse: s.warehouse_name.clone(),
            admin_console_url: None,
            stage_name: s.stage_name.clone(),
            stage_kind: s.stage_kind,
            peers: s.stages.clone(),
            agent_writes: true,
            agent_pods: s.agent_image.is_some(),
        })
        .into_response(),
        Some(Extension(p)) => {
            let id = &p.identity;
            // `require_auth` inserts the facts next to the principal; a router that
            // mounts the handler without it answers the claim fields as `null`.
            let facts = facts.map(|Extension(f)| f).unwrap_or_default();
            Json(OidcMe {
                user: &id.display_name,
                auth_mode: "oidc",
                shared_account: shared_accounts::is_shared(&s.shared_accounts, &id.display_name),
                warehouse: &s.warehouse_name,
                sub: &id.sub,
                email: id.email.as_deref(),
                name: id.name.as_deref(),
                groups: &id.groups,
                roles: &id.roles,
                groups_overage: id.groups_overage,
                is_admin: id.is_admin,
                via: p.via,
                identity_forwarding: s.forward_identity,
                // How administrators are decided, and where the console is, are an
                // administrator's business: everybody else gets `null`.
                admin_console_url: s.admin_console_url.as_deref().filter(|_| id.is_admin),
                admin_group: facts.admin_group.as_deref().filter(|_| id.is_admin),
                admin_by: facts.admin_by.filter(|_| id.is_admin),
                session_expires_at: facts.session_expires_at,
                stage_name: s.stage_name.as_deref(),
                stage_kind: s.stage_kind,
                peers: s.stages.clone(),
                agent_writes: s.may_use_agent(Some(id)),
                agent_pods: s.agent_image.is_some(),
            })
            .into_response()
        }
    }
}

/// What the readiness probe answers.
#[derive(Serialize, utoipa::ToSchema)]
struct Health {
    /// Always `ok`.
    status: &'static str,
    db: db::DbStatus,
    /// Whether this instance has a Superset service user, so a bundle can import dashboards.
    superset: bool,
}

/// Always `200`: the kubelet's readiness probe must not take Trino queries offline because
/// the state store is down. The body says what is wrong: `db` is `up`, `down` or `disabled`.
#[utoipa::path(
    get,
    operation_id = "health",
    path = "/api/health",
    tag = "public",
    description = "The readiness probe. It answers 200 without sign-in whenever the process is up, so a state store that is down never takes Trino queries offline; `db` says what is wrong.",
    responses(
        (status = 200, description = "The process is up; `db` is the state store's state", body = Health),
    )
)]
async fn health(State(s): State<Arc<AppState>>) -> Json<Health> {
    Json(Health {
        status: "ok",
        db: db::status(s.db.as_ref()).await,
        superset: s.superset.is_some(),
    })
}

#[utoipa::path(
    get,
    operation_id = "trino_cluster",
    path = "/api/trino/cluster",
    tag = "internal",
    description = "The query engine coordinator's own status page (`/v1/info`), passed through as the engine answers it: an object with `nodeVersion.version`, `environment`, `coordinator`, `starting` and `uptime`. The fields are the engine's and may change with its version; Nova adds nothing. The engine's own status code is passed through; when the engine cannot be reached the answer is 502 with a sentence. Administrator-only: anybody else gets 403.",
    responses(
        (status = 200, description = "The coordinator's status object, as the engine answers it", body = Object),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller is not a platform administrator", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The engine could not be reached", body = crate::openapi::ErrorResponse),
    )
)]
async fn trino_cluster(State(s): State<Arc<AppState>>) -> Response {
    // Trino 480 dropped /v1/cluster + /v1/node; coordinator status lives at /v1/info.
    proxy_get(&s, format!("{}/v1/info", s.trino_url)).await
}

async fn proxy_get(s: &AppState, url: String) -> Response {
    match s
        .http
        .get(&url)
        .header("X-Trino-User", &s.dev_user)
        .send()
        .await
    {
        Ok(r) => {
            let status = r.status();
            let body = r.bytes().await.unwrap_or_default();
            (
                StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                [("content-type", "application/json")],
                body,
            )
                .into_response()
        }
        Err(e) => {
            // The reqwest error names the internal URL it tried. Log that, answer a
            // sentence: every signed-in user sees this body.
            tracing::warn!(error = %e, "upstream request failed");
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "the query engine is not answering; try again in a minute"})),
            )
                .into_response()
        }
    }
}

/// Any unmatched path under `/api` answers JSON, never the SPA's `index.html`.
///
/// Attached to the nested API router, i.e. outside the auth layer: a script that
/// mistypes a route gets `404 not found` rather than a `401` suggesting a session
/// problem, and the body says nothing about which routes do exist.
async fn api_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({"error": "not found"})),
    )
        .into_response()
}

/// Browser hardening for everything Nova serves. Nova is an authenticated console with
/// mutating actions (SQL, loads, transfers) and `/api/*` carries per-user data, so it
/// must not be framed by another origin, sniffed into another type, or kept by anything
/// in between a person and the cluster.
///
/// `or_insert` leaves a header a handler set itself untouched: the sign-in redirects
/// already send their own `cache-control: no-store`. No `script-src`/`default-src` here
/// on purpose — Nova frames Superset and JupyterHub, and a full CSP needs the platform's
/// base domain and a ticket of its own.
async fn security_headers(req: axum::extract::Request, next: axum::middleware::Next) -> Response {
    let is_api = req.uri().path().starts_with("/api/");
    let mut res = next.run(req).await;
    let h = res.headers_mut();
    h.entry("x-content-type-options")
        .or_insert(HeaderValue::from_static("nosniff"));
    h.entry("x-frame-options")
        .or_insert(HeaderValue::from_static("SAMEORIGIN"));
    h.entry("content-security-policy")
        .or_insert(HeaderValue::from_static("frame-ancestors 'self'"));
    h.entry("referrer-policy")
        .or_insert(HeaderValue::from_static("same-origin"));
    if let Ok(value) = HeaderValue::from_str(&version::header_value()) {
        h.entry("x-stardelt-version").or_insert(value);
    }
    if is_api {
        h.entry("cache-control")
            .or_insert(HeaderValue::from_static("no-store"));
    }
    res
}

/// The served SPA shell with the instance's theme on `<html data-theme="…">`. A shell without
/// the tag gets one; anything without an `<html` tag is returned unchanged.
fn themed_index(html: &str, theme: &str) -> String {
    if let Some(start) = html.find("data-theme=\"") {
        let value = start + "data-theme=\"".len();
        if let Some(len) = html[value..].find('"') {
            return format!("{}{}{}", &html[..value], theme, &html[value + len..]);
        }
        return html.to_string();
    }
    html.replacen("<html", &format!("<html data-theme=\"{theme}\""), 1)
}

/// The whole app: the JSON API under `/api`, the SPA everywhere else, and the response
/// headers both share. `main` supplies the real state and static directory; the tests in
/// `router_tests` build the same shape, so a routing or header regression fails in CI
/// instead of at the ingress. `theme` is the instance default written into the served shell.
fn app(state: Arc<AppState>, api: Router<Arc<AppState>>, static_dir: &str, theme: &str) -> Router {
    // The shell is read per request so a replaced `index.html` (a new image) is served at once,
    // and the instance theme is written into it: no flash of the wrong palette on first paint.
    let index = {
        let dir = static_dir.to_string();
        let theme = theme.to_string();
        move || {
            let dir = dir.clone();
            let theme = theme.clone();
            async move {
                match std::fs::read_to_string(format!("{dir}/index.html")) {
                    Ok(html) => (
                        [(axum::http::header::CONTENT_TYPE, "text/html; charset=utf-8")],
                        themed_index(&html, &theme),
                    )
                        .into_response(),
                    Err(_) => StatusCode::NOT_FOUND.into_response(),
                }
            }
        }
    };
    Router::new()
        // The MCP endpoint is outside `/api` (`mcp.rs`), merged before the fallback so
        // the SPA never answers `/mcp`: with the switch off, every MCP route is its 404.
        .merge(mcp::router())
        // The fallback sits on the nested router; see `api_not_found`.
        .nest("/api", api.fallback(api_not_found))
        .route("/", get(index.clone()))
        .route("/index.html", get(index.clone()))
        .fallback_service(
            // `fallback`, not `not_found_service`: a deep link must still answer 200 with the SPA
            // (`spa_routes_still_serve_index_html`), exactly as `ServeFile` did before the theme.
            ServeDir::new(static_dir)
                .append_index_html_on_directories(false)
                .fallback(get(index)),
        )
        .layer(axum::middleware::from_fn(security_headers))
        // Spans carry the path only: query strings (e.g. the OIDC callback's `code`)
        // stay out of logs.
        .layer(TraceLayer::new_for_http().make_span_with(
            |req: &axum::http::Request<axum::body::Body>| {
                tracing::debug_span!("request", method = %req.method(), path = %req.uri().path())
            },
        ))
        .with_state(state)
}

/// `NOVA_DEFAULT_THEME`: one of the four theme ids, `graphite` when unset.
fn default_theme_from_env() -> Result<&'static str, String> {
    match std::env::var("NOVA_DEFAULT_THEME") {
        Err(_) => Ok("graphite"),
        Ok(value) => parse_theme(value.trim()),
    }
}

/// The four theme ids of the theme library (`design/themes.md`); anything else is refused.
fn parse_theme(value: &str) -> Result<&'static str, String> {
    match value {
        "" | "graphite" => Ok("graphite"),
        "dark" => Ok("dark"),
        "light" => Ok("light"),
        "silver" => Ok("silver"),
        other => Err(format!(
            "NOVA_DEFAULT_THEME must be dark, light, graphite or silver, got {other}"
        )),
    }
}

fn env_flag(name: &str) -> bool {
    matches!(
        std::env::var(name).as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE") | Ok("yes")
    )
}

/// A comma-separated list of group names from the environment, trimmed and without the
/// empty entries. Unset or empty is an empty list: no restriction.
fn env_groups(name: &str) -> Vec<String> {
    std::env::var(name)
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|group| !group.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

/// Add the platform's internal CA to a client builder when the platform hands one over
/// (`NOVA_TRINO_CA_PEM`). Every upstream client Nova builds goes through this, so a caller
/// that adds its own options (a short timeout, a redirect policy) cannot lose the trust
/// settings the shared client has.
///
/// The Trino coordinator's in-cluster TLS certificate is signed by a
/// namespace-local CA (`manifests/trino-tls.yaml` in stardelt-platform), which
/// the public WebPKI roots of course do not contain — and pointing Nova at the
/// public hostname instead would hairpin every query through the ingress and
/// fail on an air-gapped install. The value is a Secret read through
/// `secretKeyRef` (Secret `trino-ca`, key `tls.crt`) and, like the other
/// identity variables, optional: a dev install without an IdP has no HTTPS
/// listener and no certificate. The CA is *added* to the public roots; nothing
/// disables verification, and a value that is not a certificate is a startup
/// error rather than a silently ignored variable.
pub(crate) fn add_platform_ca(
    mut builder: reqwest::ClientBuilder,
) -> anyhow::Result<reqwest::ClientBuilder> {
    if let Ok(pem) = std::env::var("NOVA_TRINO_CA_PEM")
        && !pem.trim().is_empty()
    {
        let certs = reqwest::Certificate::from_pem_bundle(pem.as_bytes())
            .map_err(|e| anyhow::anyhow!("NOVA_TRINO_CA_PEM is not a certificate: {e}"))?;
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    Ok(builder)
}

/// The shared upstream HTTP client (`AppState.http`), built from [`add_platform_ca`].
fn http_client() -> anyhow::Result<reqwest::Client> {
    if let Ok(pem) = std::env::var("NOVA_TRINO_CA_PEM")
        && !pem.trim().is_empty()
    {
        info!(
            certificates = pem.matches("BEGIN CERTIFICATE").count(),
            "trusting the platform's internal CA (NOVA_TRINO_CA_PEM)"
        );
    }
    Ok(add_platform_ca(reqwest::Client::builder())?.build()?)
}

/// The realm's Keycloak admin console, derived from the configured issuer.
///
/// A Keycloak issuer ends in `/realms/<realm>` (optionally behind a base path,
/// e.g. `/auth/realms/<realm>`), so the console is `…/admin/<realm>/console/`.
/// Anything else — `dev` mode (no issuer), an external provider such as Entra ID,
/// the master realm, or an issuer with trailing segments — has no console Nova
/// could address, so the answer is `None` and the UI shows no Users link.
fn admin_console_url(issuer: &str) -> Option<String> {
    let mut url = Url::parse(issuer).ok()?;
    let segments: Vec<&str> = url.path_segments()?.filter(|s| !s.is_empty()).collect();
    let realms_at = segments.iter().rposition(|s| *s == "realms")?;
    // Exactly `/realms/<realm>` at the end; a deeper path is not a realm issuer.
    if realms_at + 2 != segments.len() {
        return None;
    }
    let realm = segments[realms_at + 1];
    if realm == "master" {
        return None;
    }
    let base = segments[..realms_at].join("/");
    let path = if base.is_empty() {
        format!("/admin/{realm}/console/")
    } else {
        format!("/{base}/admin/{realm}/console/")
    };
    url.set_path(&path);
    url.set_query(None);
    url.set_fragment(None);
    Some(url.to_string())
}

/// Routes that stay outside sign-in even in `oidc` mode: the kubelet probe,
/// the API description, `/api/volumes/{name}/presigned/{token}`, whose HMAC
/// token is the authorization, and `/api/delta-sharing/*`, which a Delta
/// Sharing client calls with the recipient's own bearer token. The document
/// carries shapes, never data, so gating it would buy nothing and cost every
/// unauthenticated client (editors, CI) a login. Everything else in
/// `api_router` / `admin_router` requires a principal in `oidc` mode.
fn public_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/health", get(health))
        .route("/openapi.json", get(openapi::serve))
        .merge(volume_files::public_router())
        // A Delta Sharing client authenticates with the recipient's bearer token, not a
        // Nova sign-in session.
        .merge(sharing::public_router())
}

/// The API route table.
///
/// Deliberately separate from `main`: axum validates path syntax when the router is
/// built and panics on anything it rejects, so a table that only exists inside `main`
/// cannot be checked by any test. That is exactly how the axum 0.8 `:param` → `{param}`
/// change reached a published image and crash-looped the Deployment while CI stayed
/// green — `api_router_builds` below now fails in CI instead.
///
/// These are the routes that sit behind sign-in in oidc mode; `/health`,
/// `/openapi.json`, `/api/volumes/{name}/presigned/{token}` and `/api/delta-sharing/*`
/// are added (unprotected) via `public_router()` in `main` — the presigned route's
/// HMAC token and the sharing recipient's bearer token are their authorization —
/// and `/auth/*` is nested after them. The
/// operator surfaces live in `admin_router()` so they can carry an
/// administrator check of their own.
fn api_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/me", get(me))
        .route("/me/model-usage", get(model_usage::mine))
        // What this process is (#55 slice 1): the footer and the update card compare it.
        .route("/version", get(version::version))
        .route("/catalog/warehouse", get(catalog::warehouse_info))
        .route("/catalog/catalogs", get(catalog::list_catalogs))
        // A catalog owner group changes only the browse/select grants of other groups
        // (stardelt/stardelt#126 slice 1): same table as the catalog routes, not admin-only.
        .route(
            "/catalogs/{name}/grants",
            put(admin_catalogs::update_owner_grants),
        )
        // The SQL compute classes and the one this caller lands in (stardelt-nova#236): read
        // from the `SqlWarehouse` objects, non-authoritative — the engine selects by identity.
        .route("/warehouses", get(warehouses::list))
        // The volumes the caller may use, with the caller's own verbs (stardelt/stardelt#2768).
        .route("/volumes", get(volumes::list))
        // Keep one class warm (platform#131 step A): Nova writes the activity annotation the
        // engine's scaler reads; the replica count stays the scaler's.
        .route("/warehouses/{name}/start", post(warehouses::start))
        // The model endpoints an administrator connected (operator#609 slice c): Ask reads
        // whether one exists, where prompts go and what the probe last found.
        .route("/model-endpoints", get(model_endpoints::list))
        // The OpenAI-compatible model proxy (stardelt#2380, agent harness slice 2): an agent
        // runtime calls the endpoint with the person's Nova token, and the budget and the
        // model call rows cover its work.
        .route(
            "/models/{endpoint}/v1/chat/completions",
            post(model_proxy::chat),
        )
        .route("/models/{endpoint}/v1/models", get(model_proxy::models))
        // A question in words, one checked SQL statement out (nova#891, Ask slice a): the
        // model receives the question and table documentation, never rows.
        .route("/ask", post(ask::ask))
        // The same question as it happens (stardelt/stardelt#2418): each tool call of an
        // agent answer arrives as a `step` event, then the answer, as `text/event-stream`.
        .route("/ask/stream", post(ask::ask_stream))
        // Start one durable autonomous Agent job in propose-only `agent` mode
        // (stardelt/stardelt#4003): answers 202 with its running summary and returns.
        .route("/ask/jobs", post(ask::ask_jobs_create))
        // The caller's running and recently finished Agent runs, reattaching to one and
        // cancelling one (stardelt/stardelt#3723 slice 1, #3729 slice 2); stored in Postgres,
        // another person's run is a 404.
        .route("/ask/runs", get(agent_jobs::list))
        .route("/ask/runs/{id}/events", get(agent_jobs::events))
        .route("/ask/runs/{id}/cancel", post(agent_jobs::cancel))
        // Nova's canonical Agent loop specification, the same JSON the MCP tool
        // `harness_config` returns; the Python harness reads it at start
        // (stardelt/stardelt#3830).
        .route("/ask/harness", get(ask::harness_config))
        // One 👍 or 👎 on the row an answer wrote (stardelt-nova#1011, Ask slice b): the model
        // check's input; somebody else's call id is a 404.
        .route("/ask/feedback", post(ask::feedback))
        // The caller's last 20 Ask conversations (nova#891 slice c); the History view reads it.
        .route("/ask/history", get(ask::history))
        // A person pins one of their own conversations, or lets it go (maintainer, 2026-11-28):
        // a pinned conversation is never pruned, and at most 20 are pinned.
        .route("/ask/history/{id}/pin", put(ask::history_pin))
        // A person deletes one of their own conversations; somebody else's id is a 404.
        .route("/ask/history/{id}", delete(ask::history_delete))
        // A data change the Agent proposed and the asking person decides on (#2417, D47): the
        // statement runs as the caller only after Approve, and another person's id is a 404.
        .route("/ask/actions", get(agent_actions::list))
        .route("/ask/actions/{id}/approve", post(agent_actions::approve))
        .route("/ask/actions/{id}/reject", post(agent_actions::reject))
        // The person's managed agent pod (#2384 slice 3b): Nova writes the `AgentPod`, the operator
        // renders it. Create/ensure, the idle heartbeat and Stop; 503 until NOVA_AGENT_IMAGE is set.
        .route(
            "/agent-pods",
            get(agent_pods::list).post(agent_pods::create),
        )
        .route("/agent-pods/{name}", delete(agent_pods::stop))
        .route("/agent-pods/{name}/heartbeat", post(agent_pods::heartbeat))
        // The person asks their own running pod (#2384 slice 4b-ii-b-2) and Nova passes the
        // harness's `text/event-stream` through; somebody else's name is a 404.
        .route("/agent-pods/{name}/ask", post(agent_pods::ask))
        // A durable pod job (#3729 slice 3): Nova dispatches it to the pod's `/v1/jobs`
        // and records its events; one running pod job per person.
        .route("/agent-pods/{name}/jobs", post(agent_pods::start_job))
        // A pod job's model proposes a checked plan and polls the person's decision
        // (#3729 slice 3); only the job's own pod or person may reach them.
        .route("/agent-jobs/{id}/propose", post(agent_actions::job_propose))
        .route(
            "/agent-jobs/{id}/proposal/{actionId}",
            get(agent_actions::job_proposal),
        )
        // A person's own agent trail (stardelt/stardelt#2471, D6): the tool calls the Agent
        // made as them, newest first. Scoped to the caller's `sub`, no administrator needed.
        .route("/agent-calls", get(mcp_audit::mine))
        // History keeps conversations, not single questions (stardelt/stardelt#2466): the
        // caller's conversations, each with every turn, its pin and its delete. The
        // per-question routes above stay for older clients.
        .route("/ask/conversations", get(ask::conversations))
        .route("/ask/conversations/{id}", get(ask::conversation))
        .route("/ask/conversations/{id}/pin", put(ask::conversation_pin))
        .route("/ask/conversations/{id}", delete(ask::conversation_delete))
        // The Spark clusters a person may use (internal#161 slice 5a): the operator translates
        // a SparkCluster into the Spark server, Nova only lists it and sets `spec.state`.
        .route("/compute", get(compute::list))
        .route("/compute/{name}/start", post(compute::start))
        .route("/compute/{name}/stop", post(compute::stop))
        .route("/compute/ensure", post(compute::ensure))
        // What is in each of them (stardelt-nova#249): one row per catalog, read in the
        // background every five minutes by the refresher (#263).
        .route("/catalog/metrics", get(catalog_metrics::get))
        .route(
            "/catalog/namespaces",
            get(catalog::list_namespaces).post(catalog::create_namespace),
        )
        // The one sample every install can have (#1816), generated and loaded as the caller.
        .route("/samples/{name}", post(samples::load))
        .route("/catalog/namespaces/{ns}/tables", get(catalog::list_tables))
        .route("/catalog/search", get(catalog_search::search))
        .route("/catalog/products", get(catalog_products::list))
        // A question with a known answer, kept as catalog context (#125 slice 1).
        .route("/catalog/evals", get(evals::list).post(evals::create))
        .route("/evals/{id}", delete(evals::delete).put(evals::update))
        // The history of an eval (#125 slice 2): an answer the runner posted, and the verdict.
        .route("/evals/{id}/runs", get(evals::runs).post(evals::create_run))
        // Nightly Agent eval suite: six fixed tasks scored on API facts (#3727).
        .route("/agent-evals", get(agent_evals::list))
        .route("/catalog/tables/{ns}/{tbl}", get(catalog::table_metadata))
        .route(
            "/catalog/tables/{ns}/{tbl}/documentation",
            get(catalog_docs::read).put(catalog_docs::update),
        )
        // Whether the data is as fresh as its owner promised (#402 slice 1): the promise is
        // the Iceberg property `stardelt.freshness`, evaluated at the read.
        .route(
            "/catalog/tables/{ns}/{tbl}/health",
            get(catalog_docs::health).put(catalog_docs::update_health),
        )
        // Every promised table, red first (#402 slice: the list half). One evaluation, the
        // same one the per-table health route makes.
        .route("/catalog/health", get(catalog_docs::list_health))
        // A question and its trusted SQL, kept per table by its owners (#911 slice 2a).
        .route(
            "/catalog/tables/{ns}/{tbl}/verified-queries",
            get(verified_queries::list).post(verified_queries::create),
        )
        .route("/verified-queries/{id}", delete(verified_queries::delete))
        // A named number over one table, declared by its owners (#124, fourth context kind):
        // stored, never executed by this API.
        .route(
            "/catalog/tables/{ns}/{tbl}/metrics",
            get(metric_definitions::list).post(metric_definitions::create),
        )
        .route("/metrics/{id}", delete(metric_definitions::delete))
        // A known answer is a test of the data: run the query as the caller and compare
        // (nova#912 slice 1).
        .route(
            "/verified-queries/{id}/check",
            post(verified_queries::check),
        )
        // Every answer of one table in one call: what a scheduled job uses (#912 slice 1b).
        .route(
            "/catalog/tables/{ns}/{tbl}/verified-queries/check",
            post(verified_queries::check_all),
        )
        // A person asks a catalog's owner group for access (#489 slice 1, D12): the request is
        // stored, the grant is applied by the approval slice.
        .route(
            "/access-requests",
            get(access_requests::list).post(access_requests::create),
        )
        .route(
            "/access-requests/{id}",
            get(access_requests::read).delete(access_requests::withdraw),
        )
        .route(
            "/catalog/tables/{ns}/{tbl}/columns/{column}/description",
            put(catalog_docs::update_column),
        )
        .route(
            "/catalog/tables/{ns}/{tbl}/history",
            get(catalog::table_history),
        )
        .route(
            "/catalog/tables/{ns}/{tbl}/rollback",
            post(catalog::table_rollback),
        )
        .route("/query", post(trino::run_query))
        .route("/jobs", get(jobs::list))
        // The caller's own saved queries (state store; 503 while it is not configured).
        .route(
            "/saved-queries",
            get(saved_queries::list).post(saved_queries::create),
        )
        .route("/saved-queries/{id}", delete(saved_queries::remove))
        .route("/saved-queries/{id}/share", post(saved_queries::share))
        .route(
            "/saved-queries/{id}/share/{group}",
            delete(saved_queries::unshare),
        )
        // Agent Skills (state store; 503 while it is not configured).
        .route(
            "/agent/skills",
            get(agent_skills::list).post(agent_skills::create),
        )
        .route(
            "/agent/skills/{id}",
            get(agent_skills::get)
                .put(agent_skills::update)
                .delete(agent_skills::remove),
        )
        // The caller's groups' notification destinations (state store; 503 while it is not set).
        .route(
            "/destinations",
            get(destinations::list).post(destinations::create),
        )
        .route("/destinations/{id}", delete(destinations::remove))
        .route("/destinations/{id}/test", post(destinations::test))
        // The query log: the caller's own queries, everybody's for administrators (state store).
        .route("/query-log", get(query_log_api::list))
        .route("/query-log/usage", get(query_log_api::usage))
        .route("/query-log/repeated", get(query_log_api::repeated))
        .route("/query-log/{id}", get(query_log_api::detail))
        .route("/query-log/{id}/profile", get(query_log_api::profile))
        .route("/query-log/{id}/history", get(query_log_api::history))
        // Lineage graph (D40): the edges the OpenLineage consumer wrote, scoped to what the
        // caller may see. Restored after #482's merge dropped the routes (nova#483).
        .route("/lineage", get(lineage_api::graph))
        // Where each column of one table comes from, from the write events' ioMetadata.
        .route("/lineage/columns", get(lineage_api::columns))
        .route("/lineage/read-tables", get(lineage_api::read_tables))
        .route("/lineage/runs/{run_id}", get(lineage_api::run_detail))
        // The caller's own settings: one JSON value per key (state store).
        .route("/settings", get(user_settings::list))
        .route(
            "/settings/{key}",
            put(user_settings::put).delete(user_settings::remove),
        )
        // Every signed-in user: what the embedded pages need (see apps::embeds). The
        // operator routes live in admin_router() instead.
        .route("/embeds", get(apps::embeds))
        // Same audience, same rule: only what a person can open, never workload data.
        .route("/apps/links", get(apps::links))
        // Connections: a person's own, their groups', and administrators' managed ones. The
        // secret store is signed in with the caller's own token (503 while it is not configured).
        .route(
            "/connections",
            get(connection_routes::list).post(connection_routes::create),
        )
        .route(
            "/connections/personal/{name}/secret",
            put(connection_routes::rotate_personal),
        )
        .route(
            "/connections/group/{group}/{name}/secret",
            put(connection_routes::rotate_group),
        )
        .route(
            "/connections/managed/{name}/secret",
            put(connection_routes::rotate_managed),
        )
        .route(
            "/connections/personal/{name}",
            delete(connection_routes::delete_personal),
        )
        .route(
            "/connections/group/{group}/{name}",
            delete(connection_routes::delete_group),
        )
        .route(
            "/connections/managed/{name}",
            delete(connection_routes::delete_managed),
        )
        // Break-glass: administrators only, group connections only, every attempt audited.
        .route(
            "/connections/group/{group}/{name}/break-glass",
            post(connection_routes::break_glass_group),
        )
        .route(
            "/connections/personal/{name}/break-glass",
            post(connection_routes::break_glass_personal),
        )
        .route(
            "/connections/managed/{name}/break-glass",
            post(connection_routes::break_glass_managed),
        )
        .route(
            "/connections/break-glass-log",
            get(connection_routes::break_glass_log),
        )
        .route("/ingest/upload", post(data::upload))
        .route("/transfer", post(data::transfer))
        // Pipelines: only the caller's groups' pipelines, administrators see all. Nova checks
        // the resource before it asks Airflow; a hidden pipeline is 404. Uncacheable.
        .merge(pipelines::router())
        // Stage comparison (nova#660 slice a): this stage's deployments against a peer's.
        .merge(stages::router())
        // The deployment record (design nova#357 slice 1): what one bundle deploy put on a
        // stage, from which commit, by whom. Uncacheable like every API route.
        .merge(deployments::router())
        // Streams: the caller's StreamApps, read-only. Uncacheable like pipelines.
        .merge(streams::router())
        // Bundle migrations: the plan half (stardelt-nova#617). Uncacheable.
        .merge(migrations::router())
        // Published notebooks: immutable versions, owner-group scoped (stardelt-nova#225).
        .merge(notebooks::router())
        .merge(volume_files::router())
        // Delta Sharing recipient tokens and discovery routes (stardelt/stardelt#49 slice 2).
        .merge(sharing::router())
        // One dashboard archive for a bundle's target (#115 a/3b2): the caller must be in
        // the bundle's owner group; the deploy-principal rule is the deployments' rule.
        .route("/dashboards/import", post(superset::import_dashboard))
        // The read the prune needs (#115 slice b): which dashboards this bundle imported, for
        // which target and at which commit. Owner-group members; a deploy principal sees its group.
        .route("/dashboards", get(superset::list_dashboards))
        // Superset as the caller (#3060/#3073): what Superset shows this person, through their
        // own exchanged token, never the service user.
        .route(
            "/superset/dashboards",
            get(superset_person::list_dashboards),
        )
        // The dashboard file checked and planned (#3060): nothing reaches Superset.
        .route(
            "/superset/dashboards/plan",
            post(superset_spec::plan_dashboard),
        )
        // Create or update one dashboard from its file, as the caller (#3060).
        .route(
            "/superset/dashboards/apply",
            post(superset_person::apply_dashboard),
        )
        // A bundle author's export (#115 a/3c): owner-group members and deploy principals
        // confined to their own group; `databases/` is dropped server-side.
        .route(
            "/dashboards/{id}/export",
            get(superset::export_dashboard_for_bundle),
        )
        // The prune half (#115 slice b): remove one dashboard this bundle imported, and only
        // a dashboard its import stamped.
        .route("/dashboards/{id}", delete(superset::delete_dashboard))
        // The caller's own JupyterHub workspace (stardelt-nova#653): read, start, stop. The
        // hub user is the caller's own sign-in name; there is no path parameter, so nobody
        // reaches somebody else's server, and Nova has no `access:servers` scope.
        .route("/workspace", get(workspace::get))
        .route("/workspace/start", post(workspace::start))
        .route("/workspace/stop", post(workspace::stop))
        // Statements: submit, poll, read in chunks, cancel by id (stardelt-nova#272).
        .merge(statements::router())
}

/// The operator surfaces: the service inventory, the workload list, the engine
/// details and the catalog permissions view. Separate from `api_router` because
/// they are the one part of the API an ordinary user has no business reading —
/// `main` puts the administrator check in front of them in `oidc` mode (see
/// `auth::require_admin`).
fn admin_router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/apps", get(apps::list))
        .route("/apps/{id}", get(apps::detail))
        .route("/workloads", get(cluster::list_handler))
        .route("/trino/cluster", get(trino_cluster))
        // Every `Catalog` of the platform and the grants on it (stardelt-nova#251):
        // the same administrator gate as the rest of this table, in `oidc` mode.
        .route("/admin/catalogs", get(admin_catalogs::list))
        // ...and the one write: a merge patch on the resource, never Lakekeeper (#253).
        .route(
            "/admin/catalogs/{name}/access",
            put(admin_catalogs::update_access),
        )
        // A new team space in one call: `<team>`, `<team>lab`, `<team>ref` and the
        // group's pipeline principal (#596). Same administrator gate.
        .route("/admin/teams", post(admin_catalogs::create_team))
        // The administrator's read of the MCP calls (stardelt-nova#970, T7): the queryable
        // copy of the one audit line per tool call. Same administrator gate.
        .route("/admin/mcp-audit", get(mcp_audit::list))
        // What the platform used of each model endpoint this month (nova#890): the Models page's
        // data. Same administrator gate.
        .route("/admin/model-usage", get(model_usage::list))
        // The full, ascending page of the query log an exporter copies into Iceberg (#31, slice 1).
        // Same administrator gate as the rest of this table.
        .route("/admin/query-log/export", get(query_log_api::export))
        // The administrator's "Probe now" on one model endpoint (operator#609): the same
        // minute-round probe, started on request. Same administrator gate.
        .route(
            "/model-endpoints/{name}/probe",
            post(model_endpoints::probe),
        )
        // The administrator's cluster form (internal#161 slice 5c): create-or-replace and
        // delete. Start/Stop stay on the public `/compute` routes.
        .route(
            "/admin/compute/{name}",
            put(compute::upsert).delete(compute::remove),
        )
        // Read every catalog's numbers again now, rather than wait for the five-minute
        // round (#263). The same administrator gate as `/api/apps` above; a non-admin
        // answers its 403 sentence.
        .route("/catalog/metrics/refresh", post(catalog_metrics::refresh))
        // The ZIP Superset exports for one dashboard (#115), for dashboard bundles. The
        // admin table is mounted behind `auth::require_admin`: administrator-only, so
        // Nova's service-user export cannot be reached by a bundle author.
        .route(
            "/admin/dashboards/{id}/export",
            get(superset::export_dashboard),
        )
        // The administrator's update check (#55 slice 2a): one read of the release feed, only
        // when this is called. Same administrator gate as the rest of this table.
        .route("/update-check", post(update::check))
        // Start one Agent eval suite run now instead of waiting for 05:00 UTC (#3727).
        .route("/admin/agent-evals/run", post(agent_evals::run_now))
        // The platform-wide Agent tool policy (#4139): enable or disable managed MCP tools
        // and set the web_fetch mode and domain allowlist. Administrator-only.
        .route(
            "/admin/agent-tools",
            get(agent_tools::get).put(agent_tools::put),
        )
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    metrics::init();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    // Fail closed: a half-configured oidc mode refuses to start.
    let auth_mode = auth::AuthMode::from_env()
        .map_err(|e| anyhow::anyhow!("refusing to start: auth configuration: {e}"))?;
    // Derived once, from the same issuer tokens are validated against. The frontend
    // never hard-codes a Keycloak host.
    let admin_console = match &auth_mode {
        auth::AuthMode::Oidc(cfg) => admin_console_url(&cfg.issuer),
        auth::AuthMode::Dev => None,
    };
    // Sign-in off: every caller is the dev administrator, and no token exists (#1621). Read
    // before `auth_mode` is consumed below.
    let auth_dev = matches!(auth_mode, auth::AuthMode::Dev);

    // Read-only cluster access for the workload view. Absence is not an error: Nova
    // runs on laptops too, and a cluster without the RBAC below simply shows apps
    // without images.
    let kube = {
        match kube::Config::infer().await {
            Ok(mut config) => {
                info!(
                    url = %config.cluster_url,
                    ca_file = ?config.root_cert_file,
                    "cluster config"
                );
                // A half-reachable API server (accepts TCP, never answers) would otherwise
                // stall every workload read for the client's 30 s default — enough to make
                // the UI feel hung on a screen a person is watching. Short timeouts turn
                // that into a fast, honest "the cluster did not answer". The in-cluster
                // round trip measures in milliseconds (2026-11-15: 3.6 ms to
                // `apiserver_version`), so 3 s leaves no room for a TLS handshake while
                // the node is in one of platform#554's I/O stalls; 10 s/15 s still ends
                // far below the client's 30 s default.
                config.connect_timeout = Some(std::time::Duration::from_secs(10));
                config.read_timeout = Some(std::time::Duration::from_secs(15));
                config.write_timeout = Some(std::time::Duration::from_secs(15));
                match kube::Client::try_from(config) {
                    Ok(client) => {
                        // One probe, so the first log names the phase that fails: kube's
                        // TraceLayer prints only hyper's "client error (Connect)" for
                        // every request.
                        match client.apiserver_version().await {
                            Ok(v) => info!(version = %v.git_version, "cluster client ready"),
                            Err(e) => {
                                warn!(error = %format!("{e:#}"), "cluster client cannot reach the API")
                            }
                        }
                        Some(client)
                    }
                    Err(e) => {
                        warn!(
                            error = %format!("{e:#}"),
                            "no cluster client — workload images will be omitted"
                        );
                        None
                    }
                }
            }
            Err(e) => {
                warn!(
                    error = %format!("{e:#}"),
                    "no cluster client — workload images will be omitted"
                );
                None
            }
        }
    };

    // Optional state store. Unset = disabled. Set = must connect and migrate, or Nova
    // refuses to start (the URL holds the password and is never logged).
    let db = match db::url_from_env() {
        None => {
            info!("NOVA_DATABASE_URL is not set — the state store is disabled");
            None
        }
        Some(url) => {
            let pool = db::connect(&url)
                .await
                .map_err(|e| anyhow::anyhow!("refusing to start: {e}"))?;
            db::migrate(&pool)
                .await
                .map_err(|e| anyhow::anyhow!("refusing to start: {e}"))?;
            if let Err(e) = agent_jobs::sweep_interrupted(&pool).await {
                tracing::warn!(error = %e, "agent jobs: the interrupted sweep failed");
            }
            if let Err(e) = agent_jobs::prune(&pool).await {
                tracing::warn!(error = %e, "agent jobs: the prune failed");
            }
            info!("state store connected, migrations applied");
            Some(pool)
        }
    };

    // One client for every upstream call, so the platform CA is trusted everywhere. The secret
    // store is plain HTTP in-cluster, so it adds no trust configuration of its own.
    let http = http_client()?;
    let store = secret_store::StoreConfig::from_env()
        .map(|cfg| secret_store::StoreClient::new(http.clone(), cfg));
    if store.is_none() {
        info!("NOVA_SECRET_STORE_URL is not set — the Connections API answers 503");
    }

    // Airflow is plain HTTP in-cluster and adds no trust configuration of its own. All three
    // variables or none: a half-configured client is a platform mistake, not a runtime guess.
    let airflow = airflow::AirflowConfig::from_env()
        .map(|cfg| airflow::AirflowClient::new(http.clone(), cfg));
    if airflow.is_none() {
        info!(
            "NOVA_AIRFLOW_URL, NOVA_AIRFLOW_USER and NOVA_AIRFLOW_PASSWORD are not all set — the pipelines API is disabled"
        );
    }

    // Nova's own sign-in at the catalog (stardelt-nova#222). Both client variables or
    // neither; a partial one refuses to start rather than calling Lakekeeper
    // unauthenticated. The endpoint is resolved below, after the sign-in provider is
    // known (stardelt-platform#611). The client secret and every token stay in `Secret` —
    // nothing here logs either.
    let catalog_env = match catalog_token::CatalogTokenEnv::from_env() {
        Ok(env) => env,
        Err(e) => anyhow::bail!("refusing to start: catalog token configuration: {e}"),
    };

    // Published notebooks (stardelt-nova#225). All four variables or none; a partial one
    // refuses to start rather than answering 503 for a bucket the platform meant to wire.
    // The secret key is a `Secret` and never printed.
    let notebooks = match notebooks::NotebookConfig::from_env() {
        Ok(None) => {
            info!("NOVA_S3_URL is not set — notebook publishing answers 503");
            None
        }
        Ok(Some(cfg)) => {
            info!(bucket = %cfg.bucket, endpoint = %cfg.endpoint, "notebook storage configured");
            Some(
                notebooks::NotebookStore::new(http.clone(), cfg)
                    .map_err(|e| anyhow::anyhow!("refusing to start: notebook storage: {e}"))?,
            )
        }
        Err(e) => anyhow::bail!("refusing to start: notebook storage configuration: {e}"),
    };

    // Volume files (stardelt/stardelt#92). Reuses the S3 endpoint and key pair for managed
    // volumes; external volumes use their own connection. The presign key always exists.
    let volume_link_key = volume_files::new_link_key()
        .map_err(|e| anyhow::anyhow!("refusing to start: volume link key: {e}"))?;
    let volume_store = match volume_files::VolumeStore::from_env(http.clone()) {
        Ok(None) => {
            info!("NOVA_S3_URL is not set — volume files answer 503");
            None
        }
        Ok(Some(store)) => {
            info!("volume storage configured");
            Some(store)
        }
        Err(e) => anyhow::bail!("refusing to start: volume storage: {e}"),
    };

    // The caller's own JupyterHub workspace (stardelt-nova#653). Both variables or neither:
    // without them the Notebooks page's workspace card says `unavailable` and still renders.
    // The service token is a `Secret` and never printed.
    // The optional showback rate (#1489). Both variables or neither: half a setting refuses
    // to start rather than showing an estimate in a currency nobody chose.
    let showback = match query_log_api::Showback::from_env() {
        Ok(Some(s)) => {
            info!(currency = %s.currency, price = s.cpu_hour_price, "showback configured");
            Some(s)
        }
        Ok(None) => None,
        Err(e) => anyhow::bail!("refusing to start: showback: {e}"),
    };

    let workspace = match workspace::WorkspaceConfig::from_env() {
        Some(cfg) => {
            info!(api = %cfg.api, idle_seconds = cfg.idle_seconds, "JupyterHub workspace configured");
            Some(cfg)
        }
        None => {
            info!(
                "NOVA_JUPYTERHUB_API_URL/NOVA_JUPYTERHUB_API_TOKEN are not set — the workspace card answers unavailable"
            );
            None
        }
    };

    // Sign-in (stardelt-nova#20). Built before the app state because the catalog's
    // service-token endpoint comes from the same discovery document (#611). A wrong
    // issuer refuses to start; an unreachable provider does not.
    let auth = match auth_mode {
        auth::AuthMode::Dev => None,
        auth::AuthMode::Oidc(cfg) => {
            if !cfg.secure_cookies() {
                tracing::warn!(public_url = %cfg.public_url, "NOVA_PUBLIC_URL is not https — session cookies are not Secure");
            }
            let a = auth::AuthState::new(*cfg, reqwest::Client::builder().build()?, db.clone());
            // Check the IdP now so a wrong issuer is a startup error. An unreachable IdP
            // is not: Nova starts, sign-in fails (closed) and discovery is retried.
            match a.provider.discovery().await {
                Ok(d) => info!(issuer = %d.issuer, "oidc discovery ok"),
                Err(e @ auth::AuthError::Misconfigured(_)) => {
                    anyhow::bail!("refusing to start: {e}")
                }
                Err(e) => {
                    tracing::warn!(reason = %e, "oidc discovery failed — sign-in unavailable until the identity provider answers")
                }
            }
            Some(a)
        }
    };

    // The hosted MCP endpoint (stardelt-nova#112): off unless `NOVA_MCP_ENABLED` is on,
    // and never without sign-in — the endpoint has no anonymous mode.
    let mcp = mcp::McpConfig::from_env(auth.is_some())
        .map_err(|e| anyhow::anyhow!("refusing to start: MCP configuration: {e}"))?;
    if let Some(cfg) = &mcp {
        info!(audience = %cfg.audience, "MCP endpoint enabled at /mcp");
    }

    // The MCP tools' engine token (stardelt/stardelt#1455): the caller's MCP token is
    // exchanged for one whose audience is `NOVA_MCP_EXCHANGE_AUDIENCE` (`trino`). Off only
    // when the variable is explicitly empty; without MCP or without sign-in there is nothing
    // to exchange, and the tools forward the caller's token as before.
    let exchange_env = match token_exchange::TokenExchangeEnv::from_env() {
        Ok(env) => env,
        Err(e) => anyhow::bail!("refusing to start: token exchange configuration: {e}"),
    };

    // The catalog's token endpoint: `NOVA_CATALOG_TOKEN_URL` when it is set, otherwise the
    // one the sign-in provider advertises (stardelt-platform#611). The discovery document
    // is the cached one the block above fetched; nothing is fetched per request. An
    // unreachable provider is not fatal — the service token stays off and Nova serves,
    // exactly as when the variables are unset. Only the catalog's token needs the document
    // at startup: the MCP exchange is resolved on its first tool call (#2620).
    let need_discovery = catalog_env.as_ref().is_some_and(|env| !env.has_token_url());
    let discovery_token_url = match auth.as_ref().filter(|_| need_discovery) {
        Some(a) => match a.provider.discovery().await {
            Ok(d) => Some(d.token_endpoint.clone()),
            Err(e) => {
                tracing::warn!(reason = %e, "token endpoint not discovered — catalog calls carry no service token");
                None
            }
        },
        None => None,
    };
    let catalog_token = match catalog_env {
        None => {
            info!(
                "NOVA_CATALOG_CLIENT_ID/NOVA_CATALOG_CLIENT_SECRET are not set — catalog calls carry no service token"
            );
            None
        }
        Some(env) => match env.resolve(discovery_token_url.clone()) {
            Ok(Some(cfg)) => {
                info!(
                    token_url = %cfg.token_url,
                    client_id = %cfg.client_id,
                    "catalog service token configured"
                );
                Some(catalog_token::CatalogToken::new(http.clone(), cfg))
            }
            Ok(None) => {
                info!(
                    "NOVA_CATALOG_CLIENT_ID/NOVA_CATALOG_CLIENT_SECRET are set but the identity provider advertises no token endpoint — catalog calls carry no service token"
                );
                None
            }
            Err(e) => anyhow::bail!("refusing to start: catalog token configuration: {e}"),
        },
    };

    // The acting client is Nova's own confidential client (`NOVA_OIDC_CLIENT_ID`/`_SECRET`,
    // the realm client `nova`), already loaded above: a person's MCP token is exchanged for an
    // engine token *as Nova*. Startup decides only that an exchange is wanted; the endpoint is
    // discovered on the first tool call, so a provider that is not up yet at boot does not cost
    // the MCP SQL tools for the life of the process (#2620).
    let exchange = match (exchange_env, mcp.is_some(), auth.clone()) {
        (Some(env), true, Some(auth)) => {
            tracing::info!(audience = %env.audience(), "MCP engine token exchange resolves on first use");
            Some(token_exchange::LazyExchange::new(auth, env, http.clone()))
        }
        _ => None,
    };

    // Superset as the caller (#3060/#3073): the person's token exchanged for `aud: superset`,
    // as Nova (the realm client `nova`, which carries the `aud-superset` mapper, #3272). Only
    // with sign-in; MCP does not have to be on, the CLI uses it too.
    let superset_exchange = auth.clone().map(|auth| {
        token_exchange::LazyExchange::new(
            auth,
            token_exchange::TokenExchangeEnv::for_audience("superset"),
            http.clone(),
        )
    });

    let superset_url =
        std::env::var("NOVA_SUPERSET_URL").unwrap_or_else(|_| "http://superset:8088".into());
    // The API base for dashboard bundles (#115) is the public https URL, the one a browser
    // uses: Superset's session cookie is `Secure`, so a session POST needs TLS. Its
    // certificate is public, so no CA is added. `NOVA_SUPERSET_API_URL` overrides it; without
    // a base domain the in-cluster URL stays (GETs work there, the import slice does not).
    let superset_api_url = std::env::var("NOVA_SUPERSET_API_URL")
        .ok()
        .map(|url| url.trim().trim_end_matches('/').to_string())
        .filter(|url| !url.is_empty())
        .or_else(|| {
            let domain = std::env::var("NOVA_BASE_DOMAIN").unwrap_or_default();
            let domain = domain.trim();
            (!domain.is_empty()).then(|| format!("https://superset.{domain}"))
        })
        .unwrap_or_else(|| superset_url.clone());

    let state = Arc::new(AppState {
        dev_user: std::env::var("NOVA_DEV_USER").unwrap_or_else(|_| "stardelt-dev".into()),
        auth_dev,
        default_theme: default_theme_from_env().map_err(anyhow::Error::msg)?,
        trino_url: std::env::var("NOVA_TRINO_URL")
            .unwrap_or_else(|_| "http://trino.stardelt.svc.cluster.local:8080".into()),
        lakekeeper_url: std::env::var("NOVA_LAKEKEEPER_URL")
            .unwrap_or_else(|_| "http://lakekeeper.stardelt.svc.cluster.local:8181".into()),
        catalog_token,
        exchange,
        superset_url,
        superset_api_url,
        superset: superset::service_user(),
        superset_exchange,
        jupyterhub_url: std::env::var("NOVA_JUPYTERHUB_URL")
            .unwrap_or_else(|_| "http://proxy-public:80".into()),
        warehouse_name: std::env::var("NOVA_WAREHOUSE_NAME").unwrap_or_else(|_| "warehouse".into()),
        stage_name: std::env::var("NOVA_STAGE_NAME")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty() && s.len() <= 24),
        stage_kind: match std::env::var("NOVA_STAGE_KIND").as_deref() {
            Ok("prod") => "prod",
            Ok("test") => "test",
            _ => "dev",
        },
        stages: stages::peers_from_env(),
        catalog_ids: RwLock::new(HashMap::new()),
        catalog_access: Mutex::new(HashMap::new()),
        catalog_access_inflight: Mutex::new(HashMap::new()),
        catalog_metrics: Mutex::new(HashMap::new()),
        metrics_in_flight: Mutex::new(HashSet::new()),
        metrics_round: tokio::sync::Mutex::new(()),
        metrics_refresh: Mutex::new(None),
        catalog_layers: Mutex::new(None),
        principal_owners: Mutex::new(None),
        http,
        shared_accounts: shared_accounts::from_env(),
        forward_identity: env_flag("NOVA_FORWARD_IDENTITY"),
        redact_query_log_literals: env_flag("NOVA_QUERY_LOG_REDACT_LITERALS"),
        showback,
        mcp,
        auth: auth.clone(),
        agent_write_groups: env_groups("NOVA_AGENT_WRITE_GROUPS"),
        jobs: Mutex::new(Vec::new()),
        kube,
        agent_image: std::env::var("NOVA_AGENT_IMAGE")
            .ok()
            .map(|image| image.trim().to_string())
            .filter(|image| !image.is_empty()),
        agent_door: std::env::var("NOVA_AGENT_DOOR_URL")
            .ok()
            .map(|template| template.trim().to_string())
            .filter(|template| !template.is_empty()),
        workloads: cluster::WorkloadCache::default(),
        admin_console_url: admin_console,
        db,
        store,
        break_glass_reads: Mutex::new(std::collections::HashMap::new()),
        run_starts: Mutex::new(std::collections::HashMap::new()),
        pipeline_creates: Mutex::new(std::collections::HashMap::new()),
        catalog_access_changes: Mutex::new(std::collections::HashMap::new()),
        team_creates: Mutex::new(HashMap::new()),
        airflow,
        table_locks: Mutex::new(HashMap::new()),
        people_touched: Mutex::new(HashMap::new()),
        notebooks,
        volume_store,
        volume_link_key,
        workspace,
        statements: Default::default(),
    });

    // The Overview's numbers are read in the background, never on a request: every five
    // minutes, with Nova's own service token, one round at a time (stardelt-nova#263).
    // Not without a catalog.
    catalog_metrics::spawn_refresher(Arc::clone(&state));
    // A preview copy removed when its recorded expiry has passed (#106 slice 2b): every ten
    // minutes, at most a hundred at once. Off without a cluster.
    previews::spawn(Arc::clone(&state));
    // The ModelEndpoint probe (stardelt-operator#609 slice c2): one round after a minute, then
    // every NOVA_MODEL_PROBE_SECONDS (a day by default); a new endpoint is probed at the first round.
    model_probe::spawn_loop(Arc::clone(&state));

    let static_dir = std::env::var("NOVA_STATIC_DIR").unwrap_or_else(|_| "/app/static".into());

    let protected = api_router();
    // Everything except /health, /openapi.json and /auth/* requires a principal
    // in oidc mode; the admin table additionally requires an administrator. In `dev` there is no IdP and
    // one user, so both tables are served as they always were.
    let api = match &auth {
        Some(a) => {
            let auth_context = auth::AuthContext {
                auth: a.clone(),
                app: state.clone(),
            };
            // Each layer is applied to the routes already in the router: /health stays
            // outside them (the kubelet probe has no session) and /auth/* is nested after
            // them (sign-in must be reachable unauthenticated). Within the admin table,
            // `require_auth` is applied last and therefore runs first — `require_admin`
            // reads the identity it put in the request extensions.
            // Order, outer to inner: `require_auth` (who are you) → `require_admin`
            // (may you) → `audit` (what did you do). The audit layer is innermost on
            // purpose: it needs the principal, and a refused request never reaches it —
            // refusals are recorded by the two middlewares themselves, with the actor
            // when they know it.
            let authed = protected
                .route_layer(axum::middleware::from_fn(audit::record_mutations))
                .route_layer(axum::middleware::from_fn_with_state(
                    auth_context.clone(),
                    auth::require_auth,
                ))
                .merge(
                    admin_router()
                        .route_layer(axum::middleware::from_fn(audit::record_mutations))
                        .route_layer(axum::middleware::from_fn(auth::require_admin))
                        .route_layer(axum::middleware::from_fn_with_state(
                            auth_context.clone(),
                            auth::require_auth,
                        )),
                );
            Router::new()
                .merge(public_router())
                .merge(authed)
                .nest("/auth", auth::router(a.clone()))
        }
        None => Router::new()
            .merge(public_router())
            .merge(protected)
            .merge(admin_router())
            .layer(axum::middleware::from_fn(audit::record_mutations))
            .nest("/auth", auth::dev_router()),
    };

    // Every public response is counted for /metrics (stardelt-operator#607).
    let app = app(state.clone(), api, &static_dir, state.default_theme)
        .layer(axum::middleware::from_fn(metrics::count_requests));

    let bind = std::env::var("NOVA_BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    info!(
        bind = %bind,
        trino = %state.trino_url,
        lakekeeper = %state.lakekeeper_url,
        warehouse = %state.warehouse_name,
        static_dir = %static_dir,
        auth = if auth.is_some() { "oidc" } else { "dev" },
        store = state.store.is_some(),
        catalog_token = state.catalog_token.is_some(),
        notebooks = state.notebooks.is_some(),
        "nova backend starting"
    );
    // Second listener for the engine's event feed; off unless NOVA_INTERNAL_ADDR is set.
    query_log_collector::start(state.db.clone(), state.kube.clone()).await?;
    pipeline_notice::spawn(state.clone());
    catalog_docs::spawn_health(Arc::clone(&state));
    if let Some(pool) = state.db.clone() {
        query_log_store::spawn_retention(pool.clone());
        mcp_audit::spawn_retention(pool.clone());
        model_calls::spawn_retention(pool.clone());
        lineage_store::spawn_retention(pool.clone());
        shared_accounts::spawn_nightly(pool, state.shared_accounts.clone());
    }
    agent_evals::spawn_nightly(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod router_tests {
    use super::*;

    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    /// An `AppState` for the routing and header tests: no cluster, no upstream. Nothing
    /// here is reached by the paths under test. Shared with `auth.rs`, whose `/api/me`
    /// tests go through the real handler.
    pub(crate) fn test_state() -> Arc<AppState> {
        test_state_with_db(None)
    }

    pub(crate) fn test_state_with_db(db: Option<sqlx::PgPool>) -> Arc<AppState> {
        build_test_state(db, "http://127.0.0.1:1", "http://127.0.0.1:1", None, None)
    }

    /// An `AppState` whose JupyterHub workspace points at `api` (`workspace.rs` tests): the
    /// handlers really call the hub.
    pub(crate) fn test_state_with_workspace(api: &str, idle_seconds: i64) -> Arc<AppState> {
        let mut state =
            build_test_state(None, "http://127.0.0.1:1", "http://127.0.0.1:1", None, None);
        Arc::get_mut(&mut state).expect("a fresh state").workspace =
            Some(workspace::WorkspaceConfig {
                api: api.to_string(),
                token: crate::auth::Secret::new("hub-token"),
                idle_seconds,
            });
        state
    }

    /// An `AppState` with a cluster client (`admin_catalogs.rs`): the `Catalog` rows come
    /// from the API server the client points at.
    pub(crate) fn test_state_with_kube(kube: kube::Client) -> Arc<AppState> {
        build_test_state(
            None,
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            Some(kube),
        )
    }

    /// A kube client whose API server answers ModelEndpoint lists with `items`.
    pub(crate) async fn fake_model_endpoints(items: Vec<serde_json::Value>) -> kube::Client {
        use std::sync::Arc;

        use axum::{Json, Router, extract::State, routing::get};

        async fn list(State(items): State<Arc<Vec<serde_json::Value>>>) -> Json<serde_json::Value> {
            Json(serde_json::json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "ModelEndpointList",
                "metadata": { "resourceVersion": "1" },
                "items": *items
            }))
        }
        let app = Router::new()
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/modelendpoints",
                get(list),
            )
            .with_state(Arc::new(items));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the fake API");
        let addr = listener.local_addr().expect("the fake API address");
        tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .expect("serve the fake API");
        });
        let url = format!("http://{addr}").parse().expect("a URL");
        kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
    }

    /// Turns Nova's MCP endpoint on in a test state so Agent mode is reachable.
    pub(crate) fn enable_mcp(state: &mut Arc<AppState>) {
        let s = Arc::get_mut(state).expect("a fresh state");
        s.mcp = Some(mcp::McpConfig {
            audience: "stardelt-mcp".into(),
            max_rows: 200,
            query_timeout: std::time::Duration::from_secs(60),
            allowed_clients: vec![],
            allowed_groups: vec![],
            calls_per_minute: 60,
            calls: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            writes_per_hour: 20,
            writes: std::sync::Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
        });
    }

    /// An `AppState` with a cluster client and an agent image (`agent_pods.rs` tests).
    /// A cluster client whose API server answers `Catalog` GETs from `items` (#4225).
    pub(crate) async fn fake_catalogs(items: Vec<serde_json::Value>) -> kube::Client {
        use axum::{
            Json, Router,
            extract::{Path, State},
            http::StatusCode,
            routing::get,
        };

        async fn one(
            State(items): State<Arc<Vec<serde_json::Value>>>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
            items
                .iter()
                .find(|item| item["metadata"]["name"] == name.as_str())
                .cloned()
                .map(Json)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        Json(serde_json::json!({
                            "kind": "Status",
                            "apiVersion": "v1",
                            "status": "Failure",
                            "reason": "NotFound",
                            "code": 404,
                            "message": format!("catalogs.stardelt.io \"{name}\" not found")
                        })),
                    )
                })
        }

        let app = Router::new()
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs/{name}",
                get(one),
            )
            .with_state(Arc::new(items));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}").parse().unwrap();
        kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
    }

    pub(crate) fn test_state_with_kube_and_image(
        kube: kube::Client,
        image: Option<&str>,
    ) -> Arc<AppState> {
        let mut state = test_state_with_kube(kube);
        Arc::get_mut(&mut state).expect("a fresh state").agent_image = image.map(str::to_string);
        state
    }

    /// An `AppState` with a cluster client and a volume store pointed at `s3` (`volume_files.rs` tests).
    /// `link_key` fixes the presigned-link HMAC key; `None` generates a fresh random one.
    pub(crate) fn test_state_with_volumes(
        kube: kube::Client,
        s3: &str,
        link_key: Option<[u8; 32]>,
    ) -> Arc<AppState> {
        let mut state = test_state_with_kube(kube);
        let store = volume_files::VolumeStore::new(
            reqwest::Client::new(),
            notebooks::NotebookConfig {
                endpoint: Url::parse(s3).expect("fake S3 URL"),
                access_key: "test-access-key".into(),
                secret_key: crate::auth::Secret::new("test-secret-key"),
                bucket: "volumes".into(),
            },
        )
        .expect("volume store");
        let key = link_key
            .or_else(|| volume_files::new_link_key().ok())
            .unwrap_or([0u8; 32]);
        let state_mut = Arc::get_mut(&mut state).expect("a fresh state");
        state_mut.volume_store = Some(store);
        state_mut.volume_link_key = key;
        state
    }

    /// An `AppState` whose agent pod's door is a local server (`agent_pods.rs` proxy tests).
    pub(crate) fn test_state_with_agent_door(kube: kube::Client, door: &str) -> Arc<AppState> {
        let image = format!("ghcr.io/stardelt/agent@sha256:{}", "0".repeat(64));
        let mut state = test_state_with_kube_and_image(kube, Some(image.as_str()));
        Arc::get_mut(&mut state).expect("a fresh state").agent_door = Some(door.to_string());
        state
    }

    /// An `AppState` for the catalog-token tests (`catalog_token.rs`): the handlers really
    /// call Lakekeeper, with the fakes' URLs and the service-token client under test (or
    /// `None` for today's unauthenticated behaviour).
    pub(crate) fn catalog_test_state(
        lakekeeper_url: &str,
        catalog_token: Option<catalog_token::CatalogToken>,
    ) -> Arc<AppState> {
        build_test_state(
            None,
            "http://127.0.0.1:1",
            lakekeeper_url,
            catalog_token,
            None,
        )
    }

    /// An `AppState` for the catalog tests (`catalog.rs`): both upstreams are fakes, so
    /// `SHOW CATALOGS` and the warehouse list are answered by the test.
    pub(crate) fn catalog_scope_test_state(trino_url: &str, lakekeeper_url: &str) -> Arc<AppState> {
        build_test_state(None, trino_url, lakekeeper_url, None, None)
    }

    /// A state whose catalog (Lakekeeper) is the server at `lakekeeper_url`.
    pub(crate) fn test_state_with_lakekeeper(lakekeeper_url: &str) -> Arc<AppState> {
        build_test_state(None, "http://127.0.0.1:1", lakekeeper_url, None, None)
    }
    /// A state whose engine is the server at `trino_url`.
    pub(crate) fn test_state_with_trino(trino_url: &str) -> Arc<AppState> {
        build_test_state(None, trino_url, "http://127.0.0.1:1", None, None)
    }
    pub(crate) fn test_state_with_stage(
        stage_name: Option<String>,
        stage_kind: &'static str,
    ) -> Arc<AppState> {
        build_test_state_full(
            None,
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            None,
            stage_name,
            stage_kind,
            None,
            "graphite",
        )
    }
    /// An `AppState` for the engine-token tests (`token_exchange.rs`, `mcp.rs`): the MCP
    /// endpoint is on in spirit, the caller's token is exchanged at the fake IdP the
    /// `TokenExchange` points at, and the engine is the server at `trino_url`.
    pub(crate) fn test_state_with_exchange(
        trino_url: &str,
        exchange: token_exchange::TokenExchange,
    ) -> Arc<AppState> {
        build_test_state_full(
            None,
            trino_url,
            "http://127.0.0.1:1",
            None,
            None,
            None,
            "dev",
            Some(token_exchange::LazyExchange::fixed(exchange)),
            "graphite",
        )
    }

    /// An `AppState` for `superset_person.rs`: the caller's token is exchanged at the fake IdP
    /// `exchange` points at, and Superset is the server at `superset_api_url`.
    pub(crate) fn test_state_with_superset(
        superset_api_url: &str,
        exchange: token_exchange::TokenExchange,
    ) -> Arc<AppState> {
        let mut state = Arc::try_unwrap(build_test_state(
            None,
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            None,
        ))
        .ok()
        .expect("a state nobody else holds yet");
        state.superset_api_url = superset_api_url.to_string();
        state.superset_exchange = Some(token_exchange::LazyExchange::fixed(exchange));
        Arc::new(state)
    }

    fn build_test_state(
        db: Option<sqlx::PgPool>,
        trino_url: &str,
        lakekeeper_url: &str,
        catalog_token: Option<catalog_token::CatalogToken>,
        kube: Option<kube::Client>,
    ) -> Arc<AppState> {
        build_test_state_full(
            db,
            trino_url,
            lakekeeper_url,
            catalog_token,
            kube,
            None,
            "dev",
            None,
            "graphite",
        )
    }
    /// An `AppState` whose instance default theme is `theme` (`the_served_shell_carries_the_instance_theme`).
    pub(crate) fn test_state_with_theme(theme: &'static str) -> Arc<AppState> {
        build_test_state_full(
            None,
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            None,
            None,
            "dev",
            None,
            theme,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn build_test_state_full(
        db: Option<sqlx::PgPool>,
        trino_url: &str,
        lakekeeper_url: &str,
        catalog_token: Option<catalog_token::CatalogToken>,
        kube: Option<kube::Client>,
        stage_name: Option<String>,
        stage_kind: &'static str,
        exchange: Option<token_exchange::LazyExchange>,
        default_theme: &'static str,
    ) -> Arc<AppState> {
        Arc::new(AppState {
            dev_user: "test".into(),
            auth_dev: false,
            default_theme,
            trino_url: trino_url.into(),
            lakekeeper_url: lakekeeper_url.into(),
            shared_accounts: vec![],
            catalog_token,
            exchange,
            superset_url: "http://127.0.0.1:1".into(),
            superset_api_url: "http://127.0.0.1:1".into(),
            superset: None,
            superset_exchange: None,
            jupyterhub_url: "http://127.0.0.1:1".into(),
            warehouse_name: "warehouse".into(),
            stage_name,
            stage_kind,
            stages: Vec::new(),
            catalog_ids: RwLock::new(HashMap::new()),
            catalog_access: Mutex::new(HashMap::new()),
            catalog_access_inflight: Mutex::new(HashMap::new()),
            catalog_metrics: Mutex::new(HashMap::new()),
            metrics_in_flight: Mutex::new(HashSet::new()),
            metrics_round: tokio::sync::Mutex::new(()),
            metrics_refresh: Mutex::new(None),
            catalog_layers: Mutex::new(None),
            principal_owners: Mutex::new(None),
            http: reqwest::Client::new(),
            forward_identity: false,
            redact_query_log_literals: false,
            showback: None,
            mcp: None,
            auth: None,
            agent_write_groups: Vec::new(),
            jobs: Mutex::new(Vec::new()),
            kube,
            agent_image: None,
            agent_door: None,
            workloads: cluster::WorkloadCache::default(),
            admin_console_url: admin_console_url("https://id.example.com/realms/stardelt"),
            db,
            store: None,
            break_glass_reads: Mutex::new(std::collections::HashMap::new()),
            run_starts: Mutex::new(std::collections::HashMap::new()),
            pipeline_creates: Mutex::new(std::collections::HashMap::new()),
            catalog_access_changes: Mutex::new(std::collections::HashMap::new()),
            team_creates: Mutex::new(std::collections::HashMap::new()),
            airflow: None,
            table_locks: Mutex::new(std::collections::HashMap::new()),
            people_touched: Mutex::new(std::collections::HashMap::new()),
            notebooks: None,
            volume_store: None,
            volume_link_key: [0u8; 32],
            workspace: None,
            statements: Default::default(),
        })
    }

    #[test]
    fn admin_console_url_from_keycloak_issuer() {
        assert_eq!(
            admin_console_url("https://id.example.com/realms/stardelt").as_deref(),
            Some("https://id.example.com/admin/stardelt/console/")
        );
        // A trailing slash on the issuer is normal in Keycloak discovery documents.
        assert_eq!(
            admin_console_url("https://id.example.com/realms/stardelt/").as_deref(),
            Some("https://id.example.com/admin/stardelt/console/")
        );
        // Keycloak behind a base path keeps it.
        assert_eq!(
            admin_console_url("https://example.com/auth/realms/stardelt").as_deref(),
            Some("https://example.com/auth/admin/stardelt/console/")
        );
        // A realm console, not realm ownership, and not another provider.
        assert_eq!(
            admin_console_url("https://id.example.com/realms/master"),
            None
        );
        assert_eq!(
            admin_console_url("https://login.microsoftonline.com/tenant/v2.0"),
            None
        );
        assert_eq!(
            admin_console_url("https://id.example.com/realms/stardelt/extra"),
            None
        );
        assert_eq!(admin_console_url("not a url"), None);
    }

    /// A static directory holding only `index.html`, so the SPA fallback behaves the way
    /// the image's `/app/static` does. Removed when the test ends.
    pub(crate) struct StaticDir(std::path::PathBuf);

    impl StaticDir {
        pub(crate) fn new(tag: &str) -> Self {
            let dir = std::env::temp_dir().join(format!("nova-test-{tag}-{}", std::process::id()));
            std::fs::create_dir_all(&dir).expect("temp static dir");
            std::fs::write(dir.join("index.html"), "<!doctype html><title>nova</title>")
                .expect("index.html");
            Self(dir)
        }

        pub(crate) fn path(&self) -> &str {
            self.0.to_str().expect("utf-8 temp path")
        }
    }

    impl Drop for StaticDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) fn test_app(tag: &str) -> (Router, StaticDir) {
        let dir = StaticDir::new(tag);
        let state = test_state();
        let app = app(state.clone(), api_router(), dir.path(), state.default_theme);
        (app, dir)
    }

    async fn get(app: Router, uri: &str) -> Response {
        app.oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    fn header<'a>(response: &'a Response, name: &str) -> Option<&'a str> {
        response
            .headers()
            .get(name)
            .and_then(|value| value.to_str().ok())
    }

    /// D40's lineage routes are wired into the API table. A request must reach a handler
    /// (it answers with whatever the extractor does), never the JSON 404 of an unknown
    /// path: nova#482's merge dropped the two `route` lines while the handlers stayed.
    #[tokio::test]
    async fn the_lineage_routes_are_registered() {
        let (app, _dir) = test_app("lineage-registered");
        for uri in [
            "/api/lineage",
            "/api/lineage/read-tables",
            "/api/lineage/runs/00000000-0000-0000-0000-000000000000",
        ] {
            let response = get(app.clone(), uri).await;
            assert_ne!(
                response.status(),
                StatusCode::NOT_FOUND,
                "{uri} is not registered in api_router"
            );
        }
    }

    /// The workspace routes are wired into the API table (#653): each request reaches its
    /// handler, never the JSON 404 of an unknown path.
    #[tokio::test]
    async fn the_workspace_routes_are_registered() {
        let (app, _dir) = test_app("workspace-registered");
        for uri in [
            "/api/workspace",
            "/api/workspace/start",
            "/api/workspace/stop",
        ] {
            let request = Request::builder()
                .method(if uri == "/api/workspace" {
                    "GET"
                } else {
                    "POST"
                })
                .uri(uri)
                .body(Body::empty())
                .unwrap();
            let response = app.clone().oneshot(request).await.unwrap();
            assert_ne!(
                response.status(),
                StatusCode::NOT_FOUND,
                "{uri} is not registered in api_router"
            );
        }
    }

    /// `GET /api/openapi.json` is served outside sign-in and carries the
    /// generated document with the crate version — shapes, never data.
    #[tokio::test]
    async fn openapi_document_is_public_and_versioned() {
        let dir = StaticDir::new("openapi");
        // Same shape as `main` in dev mode: public routes merged next to the
        // API table, no auth layer anywhere.
        let api = Router::new()
            .merge(public_router())
            .merge(api_router())
            .merge(admin_router());
        let state = test_state();
        let app = app(state.clone(), api, dir.path(), state.default_theme);
        let response = get(app, "/api/openapi.json").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header(&response, "content-type"),
            Some("application/json"),
            "the document is JSON"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            value["info"]["version"].as_str(),
            Some(env!("CARGO_PKG_VERSION")),
            "the version field follows the crate version"
        );
        assert!(
            value["paths"].get("/api/me").is_some(),
            "the document describes /api/me"
        );
    }

    /// `GET /api/version` answers what the running process is (#55 slice 1, #1701).
    #[tokio::test]
    async fn version_answers_the_crate_version() {
        let dir = StaticDir::new("version");
        let api = Router::new().merge(public_router()).merge(api_router());
        let state = test_state();
        let app = app(state.clone(), api, dir.path(), state.default_theme);
        let response = get(app, "/api/version").await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(value["version"], env!("CARGO_PKG_VERSION"));
    }

    /// Without `NOVA_DATABASE_URL` the probe still answers 200 and says why.
    #[tokio::test]
    async fn health_reports_a_disabled_state_store() {
        let dir = StaticDir::new("health");
        // `/health` lives in `public_router()`, not in `api_router()`.
        let api = Router::new().merge(public_router()).merge(api_router());
        let state = test_state();
        let app = app(state.clone(), api, dir.path(), state.default_theme);
        let response = get(app, "/api/health").await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"status": "ok", "db": "disabled", "superset": false})
        );
    }

    /// One request through `app`; the answer's status and JSON body (`null` when empty).
    async fn call(
        app: &Router,
        method: &str,
        uri: &str,
        body: Option<&str>,
    ) -> (StatusCode, serde_json::Value) {
        let mut request = Request::builder().method(method).uri(uri);
        if body.is_some() {
            request = request.header("content-type", "application/json");
        }
        let request = request
            .body(body.map_or_else(Body::empty, |b| Body::from(b.to_string())))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, value)
    }

    /// A verified query is checked before the state store is consulted, so an installation
    /// without a database still refuses a write: a good body says the store is missing, and
    /// a statement that is not a read says why, in the classifier's own sentence.
    #[tokio::test]
    async fn verified_queries_validate_before_the_state_store() {
        let (app, _dir) = test_app("verified-503");
        let uri = "/api/catalog/tables/sales/orders/verified-queries";
        let (status, body) = call(
            &app,
            "POST",
            uri,
            Some(r#"{"question":"Revenue last month, net of returns?","sql":"select 1"}"#),
        )
        .await;
        assert_eq!(
            (status, body),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({"error": "this needs Nova's database, and this installation has none; ask your administrator"})
            )
        );
        let (status, body) = call(
            &app,
            "POST",
            uri,
            Some(r#"{"question":"q","sql":"DELETE FROM x"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            serde_json::json!(
                crate::mcp::classify("DELETE FROM x", false).expect_err("a write is refused")
            )
        );
        // The delete route is wired, and a path that cannot be an id is the plain 404.
        let (status, body) = call(&app, "DELETE", "/api/verified-queries/abc", None).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"error": "not found"})
            )
        );
        // The table's bulk check is wired and, without a database, says so before it calls
        // the catalog (#912 slice 1b).
        let (status, body) = call(
            &app,
            "POST",
            "/api/catalog/tables/sales/orders/verified-queries/check",
            None,
        )
        .await;
        assert_eq!(
            (status, body),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                serde_json::json!({"error": "this needs Nova's database, and this installation has none; ask your administrator"})
            )
        );
    }

    /// Without `NOVA_DATABASE_URL` the saved-query routes say so, in JSON; a path that
    /// cannot be an id is a plain 404.
    #[tokio::test]
    async fn saved_queries_answer_503_without_a_state_store() {
        let (app, _dir) = test_app("saved-503");
        let unavailable = serde_json::json!({"error": "this needs Nova's database, and this installation has none; ask your administrator"});
        let (status, body) = call(&app, "GET", "/api/saved-queries", None).await;
        assert_eq!(
            (status, body),
            (StatusCode::SERVICE_UNAVAILABLE, unavailable.clone())
        );
        let post = r#"{"title":"t","sql":"select 1"}"#;
        let (status, body) = call(&app, "POST", "/api/saved-queries", Some(post)).await;
        assert_eq!(
            (status, body),
            (StatusCode::SERVICE_UNAVAILABLE, unavailable.clone())
        );
        let (status, body) = call(&app, "DELETE", "/api/saved-queries/7", None).await;
        assert_eq!(
            (status, body),
            (StatusCode::SERVICE_UNAVAILABLE, unavailable)
        );
        let (status, body) = call(&app, "DELETE", "/api/saved-queries/abc", None).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"error": "not found"})
            )
        );
        // A malformed body is still the JSON 4xx every route answers.
        let (status, body) = call(&app, "POST", "/api/saved-queries", Some("{bad")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].is_string());
    }

    /// A signed-in caller, as `require_auth` would have put it in the request.
    fn signed_in(sub: &str) -> auth::Principal {
        auth::Principal {
            identity: auth::Identity {
                sub: sub.into(),
                display_name: sub.into(),
                email: None,
                name: None,
                groups: vec![],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: None,
            client_id: None,
        }
    }

    /// The API on a real database, with `who` signed in (`None` = `dev` mode).
    fn saved_query_app(pool: sqlx::PgPool, who: Option<&str>, dir: &StaticDir) -> Router {
        let mut api = api_router();
        if let Some(sub) = who {
            api = api.layer(Extension(signed_in(sub)));
        }
        let state = test_state_with_db(Some(pool));
        app(state.clone(), api, dir.path(), state.default_theme)
    }

    /// A signed-in caller in a set of groups, as `require_auth` would have put it.
    fn signed_in_with_groups(sub: &str, groups: &[&str]) -> auth::Principal {
        let mut principal = signed_in(sub);
        principal.identity.groups = groups.iter().map(|g| (*g).to_string()).collect();
        principal
    }

    /// The API on a real database, with `who` signed in and carrying `groups`.
    fn saved_query_app_in_groups(
        pool: sqlx::PgPool,
        who: &str,
        groups: &[&str],
        dir: &StaticDir,
    ) -> Router {
        let api = api_router().layer(Extension(signed_in_with_groups(who, groups)));
        let state = test_state_with_db(Some(pool));
        app(state.clone(), api, dir.path(), state.default_theme)
    }

    /// Alice saves a query and shares it with `analytics`. Its members see it with
    /// `owner_sub` and `shared_with`; nobody but Alice can unshare or delete it.
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn saved_queries_shared_with_a_group_reach_its_members() {
        let pool = db::test_support::migrated_pool().await;
        let dir = StaticDir::new("saved-share");
        let alice = saved_query_app(pool.clone(), Some("alice-sub"), &dir);
        let bob = saved_query_app_in_groups(pool.clone(), "bob-sub", &["analytics"], &dir);
        let carol = saved_query_app_in_groups(pool.clone(), "carol-sub", &["sales"], &dir);
        let dev = saved_query_app(pool, None, &dir);

        let post = r#"{"title":"Daily trips","sql":"select 1","warehouse":""}"#;
        let (status, row) = call(&alice, "POST", "/api/saved-queries", Some(post)).await;
        assert_eq!(status, StatusCode::CREATED);
        let id = row["id"].as_i64().unwrap();
        assert_eq!(row["owner_sub"], "alice-sub");
        assert_eq!(row["shared_with"], serde_json::json!([]));

        // Share; a repeat and a foreign id are still 204 and change nothing.
        let share = r#"{"group":"analytics"}"#;
        let uri = format!("/api/saved-queries/{id}/share");
        assert_eq!(
            call(&alice, "POST", &uri, Some(share)).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&alice, "POST", &uri, Some(share)).await.0,
            StatusCode::NO_CONTENT
        );
        let foreign = format!("/api/saved-queries/{}/share", id + 1000);
        assert_eq!(
            call(&alice, "POST", &foreign, Some(share)).await.0,
            StatusCode::NO_CONTENT
        );

        // Bob sees it; Carol and the dev user do not.
        let (status, list) = call(&bob, "GET", "/api/saved-queries", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["id"], id);
        assert_eq!(list[0]["owner_sub"], "alice-sub");
        assert_eq!(list[0]["shared_with"], serde_json::json!(["analytics"]));
        assert_eq!(
            call(&carol, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );
        assert_eq!(
            call(&dev, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );

        // A member cannot delete or unshare the row; both answer the same 404 as a
        // missing id.
        let delete = format!("/api/saved-queries/{id}");
        assert_eq!(
            call(&bob, "DELETE", &delete, None).await.0,
            StatusCode::NOT_FOUND
        );
        let unshare = format!("/api/saved-queries/{id}/share/analytics");
        assert_eq!(
            call(&bob, "DELETE", &unshare, None).await.0,
            StatusCode::NOT_FOUND
        );

        // A malformed group is a 400 with a sentence, not a store error.
        let (status, body) = call(&alice, "POST", &uri, Some(r#"{"group":"bad group!"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("group must be"));

        // Alice can unshare (once); Bob's list is empty again.
        assert_eq!(
            call(&alice, "DELETE", &unshare, None).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&alice, "DELETE", &unshare, None).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(&bob, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );

        // Deleting the query removes its shares with it.
        assert_eq!(
            call(&alice, "POST", &uri, Some(share)).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&alice, "DELETE", &delete, None).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&bob, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn saved_queries_belong_to_their_owner() {
        let pool = db::test_support::migrated_pool().await;
        let dir = StaticDir::new("saved-owner");
        let alice = saved_query_app(pool.clone(), Some("alice-sub"), &dir);
        let bob = saved_query_app(pool.clone(), Some("bob-sub"), &dir);
        let dev = saved_query_app(pool, None, &dir);

        // Alice saves one: 201 and the stored row, trimmed.
        let post = r#"{"title":" Daily trips ","sql":"select count(*) from trips","warehouse":"warehouse"}"#;
        let (status, row) = call(&alice, "POST", "/api/saved-queries", Some(post)).await;
        assert_eq!(status, StatusCode::CREATED);
        assert_eq!(row["title"], "Daily trips");
        assert_eq!(row["sql"], "select count(*) from trips");
        assert_eq!(row["warehouse"], "warehouse");
        assert!(row["created_at"].as_i64().unwrap() > 1_700_000_000_000);
        let id = row["id"].as_i64().unwrap();

        // She sees it; Bob and the dev user do not.
        let (status, list) = call(&alice, "GET", "/api/saved-queries", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list.as_array().unwrap().len(), 1);
        assert_eq!(list[0]["id"], id);
        assert_eq!(
            call(&bob, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );
        assert_eq!(
            call(&dev, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );

        // Bob cannot delete it, and cannot tell it exists: the same 404 as a missing id.
        let uri = format!("/api/saved-queries/{id}");
        let (status, body) = call(&bob, "DELETE", &uri, None).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"error": "not found"})
            )
        );
        let (status, _) = call(&alice, "GET", "/api/saved-queries", None).await;
        assert_eq!(status, StatusCode::OK);

        // Alice can; a second delete is a 404.
        assert_eq!(
            call(&alice, "DELETE", &uri, None).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&alice, "DELETE", &uri, None).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(&alice, "GET", "/api/saved-queries", None).await.1,
            serde_json::json!([])
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn saved_queries_in_dev_mode_belong_to_the_dev_user_and_are_validated() {
        let pool = db::test_support::migrated_pool().await;
        let dir = StaticDir::new("saved-dev");
        let app = saved_query_app(pool, None, &dir);

        let (status, body) = call(
            &app,
            "POST",
            "/api/saved-queries",
            Some(r#"{"title":" ","sql":"select 1"}"#),
        )
        .await;
        assert_eq!(
            (status, body),
            (
                StatusCode::BAD_REQUEST,
                serde_json::json!({"error": "title must not be empty"})
            )
        );
        let (status, body) =
            call(&app, "POST", "/api/saved-queries", Some(r#"{"title":"t"}"#)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].is_string());

        let (status, _) = call(
            &app,
            "POST",
            "/api/saved-queries",
            Some(r#"{"title":"one","sql":"select 1"}"#),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let (_, second) = call(
            &app,
            "POST",
            "/api/saved-queries",
            Some(r#"{"title":"two","sql":"select 2"}"#),
        )
        .await;
        // Newest first.
        let (_, list) = call(&app, "GET", "/api/saved-queries", None).await;
        assert_eq!(list[0]["id"], second["id"]);
        assert_eq!(list[0]["warehouse"], "");
        assert_eq!(list.as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn settings_answer_503_without_a_state_store() {
        let (app, _dir) = test_app("settings-503");
        let unavailable = serde_json::json!({"error": "this needs Nova's database, and this installation has none; ask your administrator"});
        for (method, uri, body) in [
            ("GET", "/api/settings", None),
            ("PUT", "/api/settings/theme", Some(r#""dark""#)),
            ("DELETE", "/api/settings/theme", None),
        ] {
            let (status, answer) = call(&app, method, uri, body).await;
            assert_eq!(
                (status, answer),
                (StatusCode::SERVICE_UNAVAILABLE, unavailable.clone()),
                "{method} {uri}"
            );
        }
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn settings_are_per_person_and_validated() {
        let pool = db::test_support::migrated_pool().await;
        let dir = StaticDir::new("settings");
        let alice = saved_query_app(pool.clone(), Some("alice-sub"), &dir);
        let bob = saved_query_app(pool, Some("bob-sub"), &dir);

        assert_eq!(
            call(&alice, "GET", "/api/settings", None).await.1,
            serde_json::json!({})
        );
        let (status, body) = call(&alice, "PUT", "/api/settings/theme", Some(r#""dark""#)).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::OK,
                serde_json::json!({"key": "theme", "value": "dark"})
            )
        );
        // Replace, and store a structured value.
        call(&alice, "PUT", "/api/settings/theme", Some(r#""light""#)).await;
        call(
            &alice,
            "PUT",
            "/api/settings/query.page",
            Some(r#"{"size":50}"#),
        )
        .await;
        let (_, all) = call(&alice, "GET", "/api/settings", None).await;
        assert_eq!(
            all,
            serde_json::json!({"query.page": {"size": 50}, "theme": "light"})
        );

        // Bob has none of it, and cannot delete Alice's.
        assert_eq!(
            call(&bob, "GET", "/api/settings", None).await.1,
            serde_json::json!({})
        );
        assert_eq!(
            call(&bob, "DELETE", "/api/settings/theme", None).await.0,
            StatusCode::NOT_FOUND
        );

        // Validation: key shape and value size, both 400 JSON.
        let (status, body) = call(&alice, "PUT", "/api/settings/Bad%20Key", Some("1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().starts_with("key must be"));
        let big = format!("\"{}\"", "x".repeat(16 * 1024));
        let (status, body) = call(&alice, "PUT", "/api/settings/big", Some(&big)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            body["error"]
                .as_str()
                .unwrap()
                .starts_with("value must be at most")
        );

        // Delete: 204, then 404.
        assert_eq!(
            call(&alice, "DELETE", "/api/settings/theme", None).await.0,
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            call(&alice, "DELETE", "/api/settings/theme", None).await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            call(&alice, "GET", "/api/settings", None).await.1,
            serde_json::json!({"query.page": {"size": 50}})
        );
    }

    #[test]
    fn api_router_builds() {
        let _ = api_router();
        let _ = admin_router();
        let _ = public_router();
    }

    /// A typo in an API path must not reach the SPA's `index.html`: a caller cannot tell
    /// a 200 HTML page from a result document. One rule: unknown `/api/*` is 404 JSON.
    #[tokio::test]
    async fn unknown_api_path_is_json_404() {
        for uri in [
            "/api/nope",
            "/api",
            "/api/catalog/",
            "/api/auth/nonexistent",
        ] {
            let (app, _dir) = test_app("api-404");
            let response = get(app, uri).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(
                header(&response, "content-type"),
                Some("application/json"),
                "{uri} must answer JSON"
            );
            let bytes = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(value["error"], "not found", "{uri}");
        }
    }

    /// Client-side routes are not API routes: a deep link still gets the SPA.
    #[tokio::test]
    async fn spa_routes_still_serve_index_html() {
        for uri in ["/", "/catalog"] {
            let (app, _dir) = test_app("spa");
            let response = get(app, uri).await;
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            assert!(
                header(&response, "content-type").is_some_and(|v| v.starts_with("text/html")),
                "{uri} must serve the SPA"
            );
        }
    }

    /// The instance theme lands on the existing attribute, and a shell that marks no theme gets one.
    #[test]
    fn themed_index_replaces_the_attribute() {
        let themed = themed_index("<html lang=\"en\" data-theme=\"graphite\">", "light");
        assert!(themed.contains("data-theme=\"light\""), "{themed}");
        assert!(!themed.contains("data-theme=\"graphite\""), "{themed}");
    }

    /// A shell with no `<html` tag is a build Nova does not understand: served unchanged.
    #[test]
    fn themed_index_keeps_a_shell_without_html() {
        let shell = "<!doctype html><title>nova</title>";
        assert_eq!(themed_index(shell, "light"), shell);
    }

    /// Only the four theme ids are accepted; unset and empty mean today's `graphite`.
    #[test]
    fn the_default_theme_env_is_validated() {
        assert_eq!(parse_theme(""), Ok("graphite"));
        assert_eq!(parse_theme("graphite"), Ok("graphite"));
        assert_eq!(parse_theme("dark"), Ok("dark"));
        assert_eq!(parse_theme("light"), Ok("light"));
        assert_eq!(parse_theme("silver"), Ok("silver"));
        assert_eq!(
            parse_theme("neon"),
            Err("NOVA_DEFAULT_THEME must be dark, light, graphite or silver, got neon".into())
        );
    }

    /// The served shell carries the instance default on `/` and on a deep link, so the first
    /// paint already has the right palette (design/themes.md T2).
    #[tokio::test]
    async fn the_served_shell_carries_the_instance_theme() {
        for uri in ["/", "/catalog"] {
            let dir = StaticDir::new("theme");
            std::fs::write(
                dir.0.join("index.html"),
                "<!doctype html><html data-theme=\"graphite\"><body>nova</body></html>",
            )
            .expect("index.html");
            let state = test_state_with_theme("light");
            let app = app(state.clone(), api_router(), dir.path(), state.default_theme);
            let response = get(app, uri).await;
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            assert_eq!(
                header(&response, "content-type"),
                Some("text/html; charset=utf-8"),
                "{uri}"
            );
            let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
                .await
                .unwrap();
            let body = String::from_utf8(body.to_vec()).unwrap();
            assert!(body.contains("data-theme=\"light\""), "{uri}: {body}");
            assert!(!body.contains("data-theme=\"graphite\""), "{uri}: {body}");
        }
    }

    #[tokio::test]
    async fn security_headers_are_set_on_api_responses() {
        let (app, _dir) = test_app("headers-api");
        let response = get(app, "/api/me").await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(header(&response, "x-content-type-options"), Some("nosniff"));
        assert_eq!(header(&response, "x-frame-options"), Some("SAMEORIGIN"));
        assert_eq!(
            header(&response, "content-security-policy"),
            Some("frame-ancestors 'self'")
        );
        assert_eq!(header(&response, "referrer-policy"), Some("same-origin"));
        assert_eq!(
            header(&response, "x-stardelt-version"),
            Some(env!("CARGO_PKG_VERSION"))
        );
        // `/api/me` carries the signed-in person's sub, email and groups.
        assert_eq!(header(&response, "cache-control"), Some("no-store"));
    }

    #[tokio::test]
    async fn security_headers_are_set_on_the_spa_without_no_store() {
        let (app, _dir) = test_app("headers-spa");
        let response = get(app, "/").await;
        assert_eq!(header(&response, "x-content-type-options"), Some("nosniff"));
        assert_eq!(header(&response, "x-frame-options"), Some("SAMEORIGIN"));
        assert_eq!(
            header(&response, "content-security-policy"),
            Some("frame-ancestors 'self'")
        );
        assert_eq!(header(&response, "referrer-policy"), Some("same-origin"));
        assert_eq!(
            header(&response, "x-stardelt-version"),
            Some(env!("CARGO_PKG_VERSION"))
        );
        // Static assets are cacheable; only the API is `no-store`.
        assert_eq!(header(&response, "cache-control"), None);
    }

    /// The headers also ride on the error path the fallback exists for.
    #[tokio::test]
    async fn unknown_api_path_carries_security_headers() {
        let (app, _dir) = test_app("headers-404");
        let response = get(app, "/api/nope").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(header(&response, "cache-control"), Some("no-store"));
        assert_eq!(header(&response, "x-content-type-options"), Some("nosniff"));
    }

    fn signed_in_admin(sub: &str) -> auth::Principal {
        let mut p = signed_in(sub);
        p.identity.is_admin = true;
        p
    }

    /// The API on a real database, with `who` signed in (`None` = `dev` mode).
    fn log_app(pool: sqlx::PgPool, who: Option<auth::Principal>, dir: &StaticDir) -> Router {
        let mut api = api_router();
        if let Some(p) = who {
            api = api.layer(Extension(p));
        }
        let state = test_state_with_db(Some(pool));
        app(state.clone(), api, dir.path(), state.default_theme)
    }

    /// Two queries of alice (a select on warehouse `default`, a create-table-as on `analytics`)
    /// and one failed query of bob. Returns their ids in that order.
    async fn seed_query_log(pool: &sqlx::PgPool) -> [String; 3] {
        let mut ids = Vec::new();
        for (body, warehouse) in [
            (
                include_str!("testdata/query_log/completed_select.json"),
                "default",
            ),
            (
                include_str!("testdata/query_log/completed_ctas.json"),
                "analytics",
            ),
            (
                include_str!("testdata/query_log/completed_failed.json"),
                "default",
            ),
        ] {
            let record = query_log_event::parse(body.as_bytes()).expect("a fixture");
            ids.push(record.query_id.clone());
            query_log_store::upsert(
                pool,
                &query_log_collector::Accepted {
                    record,
                    warehouse: warehouse.into(),
                    profile: None,
                },
            )
            .await
            .expect("store a fixture");
        }
        [ids[0].clone(), ids[1].clone(), ids[2].clone()]
    }

    fn item_ids(list: &serde_json::Value) -> Vec<String> {
        list["items"]
            .as_array()
            .expect("an items array")
            .iter()
            .map(|i| i["id"].as_str().expect("an id").to_string())
            .collect()
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_query_log_shows_people_their_own_queries_and_administrators_everything() {
        let pool = db::test_support::migrated_pool().await;
        let [select, ctas, failed] = seed_query_log(&pool).await;
        let dir = StaticDir::new("query-log");
        let alice = log_app(pool.clone(), Some(signed_in("alice")), &dir);
        let bob = log_app(pool.clone(), Some(signed_in("bob")), &dir);
        let admin = log_app(pool.clone(), Some(signed_in_admin("root")), &dir);

        // Alice sees her two queries, newest first, and nothing of Bob's.
        let (status, list) = call(&alice, "GET", "/api/query-log", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(item_ids(&list), [ctas.clone(), select.clone()]);
        assert_eq!(list["items"][0]["user"], "alice");
        assert_eq!(list["items"][1]["state"], "FINISHED");
        assert_eq!(list["items"][1]["wallMs"], 2324);
        assert!(list["nextCursor"].is_null());

        // Bob sees his failed one with the engine's error code.
        let (_, list) = call(&bob, "GET", "/api/query-log", None).await;
        assert_eq!(item_ids(&list), vec![failed.clone()]);
        assert_eq!(list["items"][0]["errorCode"], "TABLE_NOT_FOUND");

        // The all scope is for administrators; the team scope is empty for now.
        let (status, body) = call(&alice, "GET", "/api/query-log?scope=all", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body["error"].as_str().unwrap().contains("administrators"));
        let (_, team) = call(&alice, "GET", "/api/query-log?scope=team", None).await;
        assert_eq!(item_ids(&team), Vec::<String>::new());

        // An administrator sees everything with scope=all, and nothing of their own.
        let (_, all) = call(&admin, "GET", "/api/query-log?scope=all", None).await;
        assert_eq!(item_ids(&all).len(), 3);
        let (_, mine) = call(&admin, "GET", "/api/query-log", None).await;
        assert_eq!(item_ids(&mine), Vec::<String>::new());

        // Filters.
        let uri = |q: &str| format!("/api/query-log?scope=all&{q}");
        let (_, failed_only) = call(&admin, "GET", &uri("state=failed"), None).await;
        assert_eq!(item_ids(&failed_only), vec![failed.clone()]);
        let (_, analytics) = call(&admin, "GET", &uri("warehouse=analytics"), None).await;
        assert_eq!(item_ids(&analytics), vec![ctas.clone()]);
        let (_, nation) = call(&admin, "GET", &uri("q=nation"), None).await;
        assert_eq!(item_ids(&nation), vec![select.clone()]);
        let (_, by_id) = call(&admin, "GET", &uri(&format!("q={failed}")), None).await;
        assert_eq!(item_ids(&by_id), vec![failed.clone()]);
        let (_, wildcard) = call(&admin, "GET", &uri("q=%25"), None).await;
        assert_eq!(
            item_ids(&wildcard),
            Vec::<String>::new(),
            "a percent sign is a literal"
        );

        // Paging one at a time visits every row once.
        let mut seen = Vec::new();
        let mut cursor = String::new();
        for _ in 0..5 {
            let (_, page) = call(&admin, "GET", &uri(&format!("limit=1{cursor}")), None).await;
            seen.extend(item_ids(&page));
            match page["nextCursor"].as_str() {
                Some(next) => cursor = format!("&cursor={next}"),
                None => break,
            }
        }
        let mut sorted = seen.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(seen.len(), 3);
        assert_eq!(sorted.len(), 3, "no row twice: {seen:?}");

        // Detail: the owner and administrators, not a stranger; a stranger gets a plain 404.
        let (status, detail) = call(&alice, "GET", &format!("/api/query-log/{select}"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            detail["sql"],
            "select 'alice-secret-literal' as c, count(*) from tpch.tiny.nation"
        );
        assert_eq!(detail["timing"]["wallMs"], 2324);
        assert_eq!(
            detail["tablesRead"],
            serde_json::json!(["tpch.tiny.nation"])
        );
        assert!(detail["error"].is_null());
        let (status, body) = call(&bob, "GET", &format!("/api/query-log/{select}"), None).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"error": "not found"})
            )
        );
        let (status, detail) = call(&bob, "GET", &format!("/api/query-log/{failed}"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["error"]["code"], "TABLE_NOT_FOUND");
        assert_eq!(
            call(&admin, "GET", &format!("/api/query-log/{select}"), None)
                .await
                .0,
            StatusCode::OK
        );
        assert_eq!(
            call(&alice, "GET", "/api/query-log/no-such-query", None)
                .await
                .0,
            StatusCode::NOT_FOUND
        );

        // A bad parameter is a sentence, not a stack trace.
        let (status, body) = call(&alice, "GET", "/api/query-log?limit=0", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(body["error"].as_str().unwrap().contains("limit"));
    }

    /// The usage answer adds the rows up with the log's visibility: alice sees her own compute,
    /// `scope=all` is the administrator's, `by=day` walks the days in order.
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn usage_adds_up_compute_with_the_query_log_visibility() {
        let pool = db::test_support::migrated_pool().await;
        seed_query_log(&pool).await;
        // The fixtures are dated 2026-10-19 and the default window is the last seven days, so
        // the seeded rows are moved into it; only their time changes, not whose they are.
        sqlx::query("UPDATE query_log SET created_at = now() - interval '1 hour'")
            .execute(&pool)
            .await
            .unwrap();
        let dir = StaticDir::new("query-log-usage");
        let alice = log_app(pool.clone(), Some(signed_in("alice")), &dir);
        let bob = log_app(pool.clone(), Some(signed_in("bob")), &dir);
        let admin = log_app(pool.clone(), Some(signed_in_admin("root")), &dir);

        // (a) Alice sees her own two queries under her own name, added up.
        let (status, usage) = call(&alice, "GET", "/api/query-log/usage", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(usage["by"], "principal");
        assert!(usage["from"].as_i64().expect("from") < usage["to"].as_i64().expect("to"));
        let items = usage["items"].as_array().expect("an items array");
        assert_eq!(items.len(), 1, "{usage}");
        assert_eq!(items[0]["key"], "alice");
        assert_eq!(usage["total"]["key"], "total");
        assert_eq!(usage["total"]["queries"], 2);
        assert_eq!(usage["total"]["failed"], 0);
        assert!(usage["total"]["cpuMs"].as_i64().expect("cpuMs") > 0);
        assert_eq!(usage["total"]["writtenBytes"], items[0]["writtenBytes"]);

        // (b) The all scope is for administrators.
        let (status, body) = call(&bob, "GET", "/api/query-log/usage?scope=all", None).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(body["error"].as_str().unwrap().contains("administrators"));

        // (c) An administrator adds everybody's up per day, oldest day first.
        let (status, usage) =
            call(&admin, "GET", "/api/query-log/usage?scope=all&by=day", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(usage["by"], "day");
        let keys: Vec<String> = usage["items"]
            .as_array()
            .expect("an items array")
            .iter()
            .map(|i| i["key"].as_str().expect("a day").to_string())
            .collect();
        assert!(!keys.is_empty(), "{usage}");
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        assert_eq!(usage["total"]["queries"], 3);

        // (d) Anything else than principal, warehouse, day or group is refused with a sentence.
        let (status, body) = call(&alice, "GET", "/api/query-log/usage?by=week", None).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"],
            "by must be principal, warehouse, day or group"
        );
    }

    /// A profile follows the rule of the detail it belongs to: the owner sees it, another
    /// person gets the same 404, and an administrator sees it. A query without a profile
    /// answers 404 with its own sentence.
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_query_profile_follows_the_visibility_of_the_detail() {
        let pool = db::test_support::migrated_pool().await;
        let [select, ctas, _] = seed_query_log(&pool).await;
        let profile = query_log_event::parse_profile(
            include_str!("testdata/query_log/completed_profile.json").as_bytes(),
        )
        .expect("a profile");
        query_log_store::upsert_profile(&pool, &select, &profile)
            .await
            .expect("store a profile");
        let dir = StaticDir::new("query-log");
        let alice = log_app(pool.clone(), Some(signed_in("alice")), &dir);
        let bob = log_app(pool.clone(), Some(signed_in("bob")), &dir);
        let admin = log_app(pool.clone(), Some(signed_in_admin("root")), &dir);

        let path = format!("/api/query-log/{select}/profile");
        let (status, body) = call(&alice, "GET", &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["operators"].as_array().expect("operators").len(), 17);
        assert!(body["plan"].as_str().expect("a plan").len() > 1_000);
        assert!(
            body["hints"].as_array().expect("hints").is_empty(),
            "{body}"
        );

        let (status, body) = call(&bob, "GET", &path, None).await;
        assert_eq!(
            (status, body),
            (
                StatusCode::NOT_FOUND,
                serde_json::json!({"error": "not found"})
            )
        );
        assert_eq!(call(&admin, "GET", &path, None).await.0, StatusCode::OK);

        // The ctas query never got a profile: 404 with a sentence, not "not found".
        let (status, body) = call(
            &alice,
            "GET",
            &format!("/api/query-log/{ctas}/profile"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            body["error"].as_str().unwrap().contains("no profile"),
            "{body}"
        );
    }

    /// The history of a statement lists its earlier runs newest first, with the median wall time
    /// and whether this run is more than twice it. The same visibility rule as the detail, and a
    /// statement run once has nothing to compare.
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_history_lists_the_runs_of_the_same_statement() {
        let pool = db::test_support::migrated_pool().await;
        let [select, ctas, _] = seed_query_log(&pool).await;
        // Two earlier runs of the same statement: same principal, same sql_hash from the seeded row.
        for (id, wall, execution) in [
            ("history-2", 900_i64, 800_i64),
            ("history-3", 1000_i64, 900_i64),
        ] {
            sqlx::query(
                "INSERT INTO query_log (query_id, state, principal, sql_text, sql_hash, created_at, ended_at, wall_ms, execution_ms, input_bytes, input_rows) \
                 SELECT $1, 'FINISHED', principal, sql_text, sql_hash, created_at - interval '1 hour', ended_at - interval '1 hour', $2, $3, 1000, 10 \
                 FROM query_log WHERE query_id = $4",
            )
            .bind(id).bind(wall).bind(execution).bind(&select)
            .execute(&pool).await.expect("an earlier run");
        }
        let dir = StaticDir::new("query-log");
        let alice = log_app(pool.clone(), Some(signed_in("alice")), &dir);
        let bob = log_app(pool.clone(), Some(signed_in("bob")), &dir);

        let path = format!("/api/query-log/{select}/history");
        let (status, body) = call(&alice, "GET", &path, None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["runs"].as_array().expect("runs").len(), 3);
        assert_eq!(body["runs"][0]["id"], select.as_str()); // the seeded row is the newest
        assert_eq!(body["medianWallMs"], 1000); // 2324, 1000, 900
        assert_eq!(body["slower"], true); // 2324 > 2 × 1000
        assert_eq!(body["runs"][1]["wallMs"], 1000);

        // Somebody else's history is a 404, exactly like a missing query.
        assert_eq!(
            call(&bob, "GET", &path, None).await.0,
            StatusCode::NOT_FOUND
        );

        // A statement run once has one run and no comparison.
        let (status, body) = call(
            &alice,
            "GET",
            &format!("/api/query-log/{ctas}/history"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["runs"].as_array().expect("runs").len(), 1);
        assert_eq!(body["slower"], false);
    }

    /// A fixture stored with an arbitrary engine user: the shape once authz 8/8 runs every
    /// query as the person's `sub`.
    async fn seed_query_log_as(pool: &sqlx::PgPool, principal: &str, fixture: &str) -> String {
        let mut record = query_log_event::parse(fixture.as_bytes()).expect("a fixture");
        record.principal = principal.to_string();
        let id = record.query_id.clone();
        query_log_store::upsert(
            pool,
            &query_log_collector::Accepted {
                record,
                warehouse: "default".into(),
                profile: None,
            },
        )
        .await
        .expect("store a fixture");
        id
    }

    fn signed_in_as(sub: &str, username: &str) -> auth::Principal {
        let mut p = signed_in(sub);
        p.identity.display_name = username.into();
        p
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn query_log_mine_matches_the_subject_and_shows_the_directory_name() {
        const ALICE_SUB: &str = "0b6b1f0e-4f0e-4d4e-8e3a-1f2a3b4c5d6e";
        const BOB_SUB: &str = "1c7c2f1f-5a1f-4e5f-9f4b-2a3b4c5d6e7f";
        const UNKNOWN_SUB: &str = "2d8d3a20-6b20-4f60-a05c-3b4c5d6e7f80";

        let pool = db::test_support::migrated_pool().await;
        // Alice is in the directory (name from the token's `name`); Bob and the third
        // subject are not, so their rows must fall back to the raw engine user.
        let directory = test_state_with_db(Some(pool.clone()));
        people::touch(
            &directory,
            &auth::Identity {
                sub: ALICE_SUB.into(),
                display_name: "alice".into(),
                email: Some("alice@example.com".into()),
                name: Some("Alice Example".into()),
                groups: vec![],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
        )
        .await;

        let alice_query = seed_query_log_as(
            &pool,
            ALICE_SUB,
            include_str!("testdata/query_log/completed_select.json"),
        )
        .await;
        let bob_query = seed_query_log_as(
            &pool,
            BOB_SUB,
            include_str!("testdata/query_log/completed_ctas.json"),
        )
        .await;
        let unknown_query = seed_query_log_as(
            &pool,
            UNKNOWN_SUB,
            include_str!("testdata/query_log/completed_failed.json"),
        )
        .await;

        let dir = StaticDir::new("query-log-sub");
        let alice = log_app(pool.clone(), Some(signed_in_as(ALICE_SUB, "alice")), &dir);

        // "Mine" is the subject: the row the engine ran as Alice's sub is hers, Bob's is not.
        let (status, list) = call(&alice, "GET", "/api/query-log", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(item_ids(&list), vec![alice_query.clone()]);
        assert_eq!(list["items"][0]["user"], ALICE_SUB, "the raw engine user");
        assert_eq!(
            list["items"][0]["userName"], "Alice Example",
            "the directory resolves the subject to a name"
        );
        assert!(
            !list.to_string().contains(BOB_SUB),
            "somebody else's query is not in the mine scope"
        );

        // The sign-in name in the same token is not a second scope: Bob's row stays out.
        let bob = log_app(pool.clone(), Some(signed_in_as(BOB_SUB, "bob")), &dir);
        let (_, bob_list) = call(&bob, "GET", "/api/query-log", None).await;
        assert_eq!(item_ids(&bob_list), vec![bob_query.clone()]);
        assert_eq!(bob_list["items"][0]["user"], BOB_SUB);
        assert!(
            bob_list["items"][0]["userName"].is_null(),
            "an unknown subject falls back to the raw value"
        );

        // The administrator sees every row and still gets names only where a person exists.
        let admin = log_app(pool.clone(), Some(signed_in_admin("root")), &dir);
        let (_, all) = call(&admin, "GET", "/api/query-log?scope=all", None).await;
        let by_id = |list: &serde_json::Value, id: &str| {
            list["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|i| i["id"] == id)
                .cloned()
                .expect("the row")
        };
        assert_eq!(all["items"].as_array().unwrap().len(), 3);
        assert_eq!(by_id(&all, &alice_query)["userName"], "Alice Example");
        assert!(by_id(&all, &bob_query)["userName"].is_null());
        assert!(by_id(&all, &unknown_query)["userName"].is_null());

        // The detail carries the same name and the raw value, and a stranger cannot open it.
        let (status, detail) = call(
            &alice,
            "GET",
            &format!("/api/query-log/{alice_query}"),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["user"], ALICE_SUB);
        assert_eq!(detail["userName"], "Alice Example");
        let (status, _) = call(&alice, "GET", &format!("/api/query-log/{bob_query}"), None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, bob_detail) =
            call(&admin, "GET", &format!("/api/query-log/{bob_query}"), None).await;
        assert_eq!(status, StatusCode::OK);
        assert!(bob_detail["userName"].is_null());

        // Nothing in either answer is a credential: no token field, no bearer, no session.
        for body in [list.to_string(), detail.to_string(), bob_detail.to_string()] {
            for word in ["token", "accessToken", "Bearer", "session"] {
                assert!(
                    !body.contains(word),
                    "a query-log answer leaked {word}: {body}"
                );
            }
        }
    }

    /// One `lineage_reads` row, as the collector writes it for a read-only query:
    /// `job_namespace` is the app, `job_name` the engine's name for the person (nova#802).
    async fn seed_read(
        pool: &sqlx::PgPool,
        job_name: &str,
        dataset: (&str, &str),
        queries: i32,
        hours_ago: i32,
    ) {
        sqlx::query(
            "INSERT INTO lineage_reads (dataset_namespace, dataset_name, day, job_namespace, job_name, queries, last_read) \
             VALUES ($1, $2, (now() - make_interval(hours => $3::int))::date, 'sql-editor', $4, $5, \
                     now() - make_interval(hours => $3::int))",
        )
        .bind(dataset.0)
        .bind(dataset.1)
        .bind(hours_ago)
        .bind(job_name)
        .bind(queries)
        .execute(pool)
        .await
        .expect("store a read");
    }

    /// The Freshness card's data keyed on the engine's name for the caller (nova#802): rows
    /// written before the platform forwarded identity carry the sign-in name, newer ones the
    /// sub, and both belong to the same person. Somebody else's reads are not listed.
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn read_tables_finds_the_persons_reads_under_the_sub_and_the_sign_in_name() {
        const ALICE_SUB: &str = "0b6b1f0e-4f0e-4d4e-8e3a-1f2a3b4c5d6e";
        const BOB_SUB: &str = "1c7c2f1f-5a1f-4e5f-9f4b-2a3b4c5d6e7f";

        let pool = db::test_support::migrated_pool().await;
        // Alice read the same table as her sub (the engine principal now) and, older, as the
        // sign-in name `alice` (a row from before identity forwarding).
        seed_read(&pool, ALICE_SUB, ("bronze.shop", "customers"), 3, 2).await;
        seed_read(&pool, "alice", ("bronze.shop", "customers"), 2, 3).await;
        // Bob's read of another table in the same catalog is not hers.
        seed_read(&pool, BOB_SUB, ("bronze.shop", "orders"), 7, 1).await;
        // Alice's own reads of an engine's inspection tables are not tables she reads (#3107).
        seed_read(
            &pool,
            ALICE_SUB,
            ("bronze.information_schema", "columns"),
            9,
            1,
        )
        .await;
        seed_read(
            &pool,
            ALICE_SUB,
            ("bronze.shop", "customers$snapshots"),
            9,
            1,
        )
        .await;

        let dir = StaticDir::new("read-tables");
        let state = build_test_state(
            Some(pool.clone()),
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
            None,
            None,
        );
        // Catalog visibility is the engine's answer; cached here so the test needs no Trino.
        state.catalog_access.lock().unwrap().insert(
            ALICE_SUB.into(),
            (
                std::time::Instant::now(),
                BTreeSet::from(["bronze".to_string()]),
            ),
        );
        let mut api = api_router();
        api = api.layer(Extension(signed_in_as(ALICE_SUB, "alice")));
        let app = app(state.clone(), api, dir.path(), state.default_theme);

        let (status, body) = call(&app, "GET", "/api/lineage/read-tables", None).await;
        assert_eq!(status, StatusCode::OK);
        let tables = body["tables"].as_array().expect("a tables array");
        assert_eq!(tables.len(), 1, "one dataset from both rows: {body}");
        assert_eq!(tables[0]["namespace"], "bronze.shop");
        assert_eq!(tables[0]["name"], "customers");
        assert_eq!(
            tables[0]["queries"], 5,
            "the sub row and the name row add up"
        );
        assert!(
            !body.to_string().contains("orders"),
            "somebody else's table is not listed: {body}"
        );
        assert!(
            !body.to_string().contains("information_schema") && !body.to_string().contains('$'),
            "system tables are not listed: {body}"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn in_dev_mode_the_one_user_is_the_operator_and_sees_all() {
        let pool = db::test_support::migrated_pool().await;
        seed_query_log(&pool).await;
        let dir = StaticDir::new("query-log-dev");
        let dev = log_app(pool, None, &dir);
        let (_, all) = call(&dev, "GET", "/api/query-log?scope=all", None).await;
        assert_eq!(item_ids(&all).len(), 3);
        let (_, mine) = call(&dev, "GET", "/api/query-log", None).await;
        assert_eq!(
            item_ids(&mine),
            Vec::<String>::new(),
            "the dev user ran none of them"
        );
    }

    #[tokio::test]
    async fn the_query_log_answers_503_without_a_state_store() {
        let dir = StaticDir::new("query-log-503");
        let state = test_state();
        let app = app(state.clone(), api_router(), dir.path(), state.default_theme);
        assert_eq!(
            call(&app, "GET", "/api/query-log", None).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            call(&app, "GET", "/api/query-log/x", None).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
    }
}
