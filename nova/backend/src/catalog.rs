//! Lakekeeper catalog proxy.
//!
//! Lakekeeper's Iceberg REST routes are prefixed by the warehouse UUID, not
//! the warehouse name. Nova maps catalog names to warehouse ids from the warehouse
//! list (`warehouse_id_for`) and caches that map.
//!
//! Every request to Lakekeeper carries Nova's own service token
//! (`catalog_token.rs`, stardelt-nova#222) when the platform configured the catalog
//! client. The caller's token is **not** forwarded to the catalog: the catalog sees one
//! identity, Nova's. **Which catalogs a person may browse is asked of Trino with that
//! person's own token** (`allowed_catalogs`): the engine's `SHOW CATALOGS` is filtered by
//! the platform's permission bridge, so Nova never re-implements the rule
//! (`design/multitenant-catalogs.md` §5.4). Nova is not the authority; it only fails
//! before the person tries.
//!
//! **The medallion layer.** The lakehouse keeps one catalog per configured layer
//! (`NOVA_CATALOG_LAYERS`) next to the catalogs that carry
//! none (stardelt-nova#109). The layer is the `stardelt.io/layer` label on the `Catalog`
//! resource, else the catalog's own name when it is a configured layer
//! ([`catalog_layers`], cached for 60 s); the catalog list, the Overview metrics and the
//! administrator page all carry it and put the configured layer order first, then the rest
//! alphabetically.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use axum::{
    Json,
    extract::{Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::Value;
use tracing::warn;

use crate::{
    AppState, admin_catalogs,
    api_json::ApiJson,
    auth::{self, Principal},
    catalog_docs, data,
    trino::error_status,
};
pub(crate) use stardelt_crds::catalog::CatalogSupervision;

/// Catalogs the engine always has and Nova never offers: `system`, the connectors'
/// information schemas, and the in-memory and TPC connectors. They answer `SHOW CATALOGS`
/// but are not lakehouse catalogs a person browses.
pub const HIDDEN_CATALOGS: [&str; 6] = [
    "system",
    "information_schema",
    "memory",
    "tpch",
    "tpcds",
    "jmx",
];

/// The prefix of the operator's read-only source catalogs (`add_source_catalogs` in
/// `operator/crates/stardelt-operator/src/controller.rs`, named `src_<connection name>` with
/// dashes turned into underscores). They are Trino-only, have no Lakekeeper warehouse, layer,
/// owner or grants, so they are not browseable catalogs in Nova's terms; they also cannot
/// collide with a warehouse catalog name because `valid_catalog` allows only lower-case
/// letters and digits (never an underscore).
pub const SOURCE_CATALOG_PREFIX: &str = "src_";

/// The Trino source header for Nova's internal catalog-visibility probe (`allowed_catalogs`).
/// It is hidden from the Query Log list, usage and repeated views, while
/// `nova-catalog` (user-initiated `COMMENT ON COLUMN`) stays visible.
pub const SOURCE_CATALOG_PROBE: &str = "nova-catalog-probe";

/// How long one person's catalog visibility is trusted before Trino is asked again.
const ACCESS_TTL: Duration = Duration::from_secs(30);

/// The default medallion layers, used when `NOVA_CATALOG_LAYERS` is unset: the default
/// configured layer order (`NOVA_CATALOG_LAYERS`). One catalog per layer,
/// next to the catalogs that carry none (stardelt-nova#109,
/// `design/data-engineer-workflow.md`).
const DEFAULT_LAYERS: [&str; 3] = ["bronze", "silver", "gold"];

/// Parse `NOVA_CATALOG_LAYERS`: comma-separated, trimmed, empty entries dropped, duplicates
/// dropped (first one wins), at most 12 entries, each at most 63 characters of
/// `[A-Za-z0-9_.-]`. `None` means unset, which is the default; `Some("")` means layers are
/// off. An invalid entry is logged once at start-up and dropped.
pub fn parse_layers(raw: Option<&str>) -> Vec<String> {
    let Some(raw) = raw else {
        return DEFAULT_LAYERS
            .iter()
            .map(|layer| (*layer).to_string())
            .collect();
    };
    let mut layers: Vec<String> = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            continue;
        }
        let valid = entry.len() <= 63
            && entry
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'));
        if !valid {
            warn!(layer = %entry, "invalid NOVA_CATALOG_LAYERS entry ignored");
            continue;
        }
        if layers.iter().any(|known| known.as_str() == entry) {
            continue;
        }
        if layers.len() >= 12 {
            warn!(layer = %entry, "NOVA_CATALOG_LAYERS has more than 12 entries; the rest are ignored");
            continue;
        }
        layers.push(entry.to_string());
    }
    layers
}

/// The configured layer order, read once per process from `NOVA_CATALOG_LAYERS` (empty
/// when layers are off).
pub fn configured_layers() -> &'static [String] {
    static CATALOG_LAYERS: OnceLock<Vec<String>> = OnceLock::new();
    CATALOG_LAYERS
        .get_or_init(|| parse_layers(std::env::var("NOVA_CATALOG_LAYERS").ok().as_deref()))
}

/// The label on a `Catalog` resource that names its medallion layer. Labels are not
/// sensitive: the value is the same string this API answers for everyone.
pub const LAYER_LABEL: &str = "stardelt.io/layer";

/// The `Catalog` label that marks a production catalog (`#103`). Only `production` is
/// meaningful today; anything else is no marker, so a typo can never read as production.
pub const ENVIRONMENT_LABEL: &str = "stardelt.io/environment";

/// How long a catalog's layer is trusted before the `Catalog` objects are listed again.
/// A label added or removed with `kubectl` shows up within a minute.
const LAYERS_TTL: Duration = Duration::from_secs(60);

/// The refusal when no catalog is open to a person. One sentence, shared with every route
/// that has to say it (`catalog_scope`, `catalog_metrics`), so the UI can match on it.
pub(crate) const NO_CATALOG_SENTENCE: &str =
    "no catalog is open to you yet; ask an administrator for access";

/// The `?catalog=` of every catalog route. Omitted means the default catalog: the
/// configured `NOVA_WAREHOUSE_NAME` when the caller may browse it, else the first one
/// they may.
#[derive(Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CatalogParam {
    /// Catalog to work in (`warehouse`, `finance`, …). Omitted, the default catalog is used.
    pub catalog: Option<String>,
}

/// OpenAPI shapes for the catalog routes (first slice of ticket #107).
///
/// Nova proxies these bodies from Lakekeeper upstream, so the structs below mirror the
/// proxied Iceberg REST shapes rather than being constructed anywhere.
/// `#[schema(rename = …)]` keeps the hyphenated Iceberg field names.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct WarehouseInfo {
    /// The configured warehouse name (`NOVA_WAREHOUSE_NAME`).
    pub name: String,
    /// The Lakekeeper warehouse id.
    pub id: String,
}

/// Iceberg `ListNamespaces` result: each namespace is a list of levels.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct NamespacesResponse {
    pub namespaces: Vec<Vec<String>>,
}

/// One Iceberg object identifier: a table or a view.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct TableIdentifier {
    pub namespace: Vec<String>,
    pub name: String,
    /// `table` or `view`. Iceberg REST lists them through two endpoints; the explorer needs to
    /// tell them apart, and only a table has `/tables/{ns}/{tbl}` metadata.
    #[schema(example = "table")]
    pub kind: String,
}

/// Iceberg `ListTables` result.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct TablesResponse {
    pub identifiers: Vec<TableIdentifier>,
}

/// Iceberg `LoadTable` result: where the metadata lives plus the metadata
/// document itself (schema, partition specs, properties). The metadata body
/// is the catalog's own document — Nova never reshapes it.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct TableMetadataResponse {
    #[schema(rename = "metadata-location")]
    pub metadata_location: String,
    pub metadata: serde_json::Value,
}

/// The created schema's name.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CreateNamespaceResponse {
    pub namespace: String,
}

/// The remote source of an external catalog (#71): read-only in v1 and its optional source
/// environment. Never the connection's secret or remote catalog URI.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CatalogExternalInfo {
    /// `spec.external.readOnly`: `true` in v1; foreign writes are refused even for admins.
    #[serde(rename = "readOnly")]
    pub read_only: bool,
    /// `spec.external.environment`, or absent when the catalog declares none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
}

/// One catalog the caller may browse, with its Lakekeeper warehouse id and its medallion
/// layer when it has one.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CatalogInfo {
    /// Catalog name, as the engine and the catalog spell it (`warehouse`, `finance`, …).
    pub name: String,
    /// The Lakekeeper warehouse id behind that name.
    pub id: String,
    /// A configured layer (the configured layer order, `NOVA_CATALOG_LAYERS`) when the
    /// catalog is a medallion layer — from the
    /// `stardelt.io/layer` label on its `Catalog` resource, else from its name. Absent for
    /// every other catalog.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub layer: Option<String>,
    /// `production` when the catalog's `Catalog` resource carries `stardelt.io/environment:
    /// production`; absent otherwise (the default is development, #103).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environment: Option<String>,
    /// The catalog's effective supervision tier (#4225): `spec.supervision` when set, else
    /// `production` for a catalog with the legacy `stardelt.io/environment: production`
    /// label, else `sandbox`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supervision: Option<String>,
    /// Where the catalog's data comes from: `internal` (the default) or `external` (#71).
    pub source: String,
    /// The remote source of an external catalog, or absent for an internal one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub external: Option<CatalogExternalInfo>,
    /// Whether the caller may write to this catalog (has write/create/manage grant).
    #[serde(rename = "canWrite")]
    pub can_write: bool,
    /// `spec.managedAccess` of the catalog's `Catalog` resource: the owner cannot grant on
    /// this catalog (false when there is no resource).
    #[serde(rename = "managedAccess")]
    pub managed_access: bool,
    /// Whether the caller may change this catalog's grants as its owner group
    /// (`PUT /api/catalogs/{name}/grants`): the catalog has a `Catalog` resource, is not
    /// external, is not managed (`managedAccess`, `managedBy`), and the caller belongs to
    /// `spec.owner` (or is the dev-mode operator).
    #[serde(rename = "canEditGrants")]
    pub can_edit_grants: bool,
    /// The group whose grants only platform administrators may change, from
    /// `NOVA_OIDC_ADMIN_GROUP` (default `stardelt-admins`); absent when administrators
    /// are decided by role only or the group mechanism is turned off. Present only when
    /// `canEditGrants` is true; when absent, no group name is reserved on the owner route.
    /// The owner group's own grants and `write`/`create`/`manage` are locked separately.
    #[serde(rename = "adminGroup", skip_serializing_if = "Option::is_none")]
    pub admin_group: Option<String>,
    /// `metadata.resourceVersion` of the catalog's `Catalog` resource, absent for a caller
    /// who cannot edit the catalog's grants or when there is no resource.
    #[serde(rename = "resourceVersion", skip_serializing_if = "Option::is_none")]
    pub resource_version: Option<String>,
    /// The GitOps tool that owns the catalog's `Catalog` resource (`Argo CD` or `Flux`), or
    /// absent when Nova is the only writer.
    #[serde(rename = "managedBy", skip_serializing_if = "Option::is_none")]
    pub managed_by: Option<String>,
    /// `metadata.generation` of the catalog's `Catalog` resource, absent for a caller who
    /// cannot edit the catalog's grants or when there is no resource.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<i64>,
    /// `status.observedGeneration` of the catalog's `Catalog` resource: the generation the
    /// last sync observed; absent for a caller who cannot edit the catalog's grants or when
    /// the resource has no status.
    #[serde(rename = "observedGeneration", skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    /// `status.conditions` of the catalog's `Catalog` resource: what the access-sync job
    /// last reported, absent for a caller who cannot edit the catalog's grants or when
    /// there is no resource or no condition.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<crate::admin_catalogs::CatalogCondition>,
    /// `spec.owner` of the catalog's `Catalog` resource: the group that owns it, or `null`
    /// when there is no resource or it names no owner (stardelt-nova#577).
    pub owner: Option<String>,
    /// `spec.description` of the catalog's `Catalog` resource, or `null`.
    pub description: Option<String>,
    /// `spec.grants` of the catalog's `Catalog` resource, in the order it declares them:
    /// one group and one verb each, empty when there is no resource or no grant.
    pub grants: Vec<crate::admin_catalogs::CatalogGrant>,
    /// `spec.tags` of the catalog's `Catalog` resource, in the order it declares them:
    /// free `key` or `key=value` tags, empty when there is no resource or no tag.
    pub tags: Vec<String>,
    /// The newest finished maintenance run of this catalog's `Catalog` resource, or `null`
    /// (operator#476 slice d).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub maintenance: Option<crate::admin_catalogs::CatalogMaintenance>,
}

/// `GET /api/catalog/catalogs`: the catalogs the caller may browse, the medallion layers
/// first.
#[derive(serde::Serialize, utoipa::ToSchema)]
pub struct CatalogsResponse {
    /// Every catalog the caller may browse (`?catalog=` accepts any of these names),
    /// ordered by the configured layer order (`NOVA_CATALOG_LAYERS`), then the rest
    /// alphabetically.
    pub catalogs: Vec<CatalogInfo>,
    /// The catalog a request without `?catalog=` works in.
    pub default: String,
    /// The platform's layer order (`NOVA_CATALOG_LAYERS`); empty when layers are off.
    pub layers: Vec<String>,
}

#[derive(Deserialize)]
pub(crate) struct WarehouseListItem {
    pub(crate) id: String,
    pub(crate) name: String,
}

#[derive(Deserialize)]
struct WarehouseList {
    warehouses: Vec<WarehouseListItem>,
}

#[derive(serde::Deserialize, utoipa::ToSchema)]
pub struct CreateNamespaceRequest {
    /// Schema name to create (surrounding whitespace is trimmed).
    pub namespace: String,
}

/// Why the warehouse id could not be resolved.
#[derive(Debug)]
pub(crate) enum WarehouseError {
    /// Nova's own service token could not be obtained (`catalog_token.rs`): the token
    /// endpoint is the problem, not the catalog.
    Token(crate::catalog_token::TokenError),
    Unreachable,
    Malformed,
    NotFound(String),
}

impl WarehouseError {
    /// 502 when the catalog did not answer or answered nonsense; 503 when Nova is pointed at a warehouse that does not exist.
    pub(crate) fn status(&self) -> StatusCode {
        match self {
            Self::Token(_) | Self::Unreachable | Self::Malformed => StatusCode::BAD_GATEWAY,
            Self::NotFound(_) => StatusCode::SERVICE_UNAVAILABLE,
        }
    }
}

impl std::fmt::Display for WarehouseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Token(e) => e.fmt(f),
            Self::Unreachable => f.write_str("the catalog is not reachable"),
            Self::Malformed => f.write_str("the catalog returned an unexpected response"),
            Self::NotFound(name) => write!(f, "warehouse '{name}' not found"),
        }
    }
}

/// The `Authorization` value a Lakekeeper request carries: Nova's service token when the
/// platform configured the catalog client (`NOVA_CATALOG_*`), nothing otherwise — an
/// unconfigured install keeps calling the `allowall` catalog exactly as before.
pub(crate) async fn lakekeeper_authorization(
    state: &AppState,
) -> Result<Option<String>, crate::catalog_token::TokenError> {
    match &state.catalog_token {
        Some(token) => token.bearer().await.map(Some),
        None => Ok(None),
    }
}

/// A catalog name: 1 to 40 characters, `[a-z][a-z0-9]*`. The rule is what the platform's
/// catalogs are named; it also keeps the name safe to use as one SQL identifier (which
/// still goes through `quote_ident`) and as one URL query value.
pub fn valid_catalog(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 40
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}

/// List every Lakekeeper warehouse, with Nova's own service token (`catalog_token.rs`).
///
/// `crate`-wide because the catalog-metrics refresher lists the same warehouses to decide
/// what to scan (`catalog_metrics.rs`, stardelt-nova#263).
pub(crate) async fn warehouse_list(
    state: &AppState,
) -> Result<Vec<WarehouseListItem>, WarehouseError> {
    let url = format!("{}/management/v1/warehouse", state.lakekeeper_url);
    let mut request = state.http.get(&url);
    if let Some(authorization) = lakekeeper_authorization(state)
        .await
        .map_err(WarehouseError::Token)?
    {
        request = request.header(reqwest::header::AUTHORIZATION, authorization);
    }
    let resp: WarehouseList = request
        .send()
        .await
        .map_err(|e| {
            warn!("lakekeeper unreachable: {e}");
            WarehouseError::Unreachable
        })?
        .json()
        .await
        .map_err(|e| {
            warn!("lakekeeper warehouse list malformed: {e}");
            WarehouseError::Malformed
        })?;
    Ok(resp.warehouses)
}

/// The medallion layer a label value names in `layers`, or `None` for anything else.
///
/// The value is trimmed and compared case-insensitively: a hand-written manifest that says
/// `Gold` means gold, and the answer is the configured spelling. A value that is not one of
/// the configured layers is ignored — the next rule (the name convention) still applies,
/// and a typo never becomes a layer of its own.
pub fn layer_value_in(layers: &[String], value: &str) -> Option<String> {
    let value = value.trim();
    layers
        .iter()
        .find(|layer| layer.eq_ignore_ascii_case(value))
        .cloned()
}

/// [`layer_value_in`] over the configured layer order.
pub fn layer_value(value: &str) -> Option<String> {
    layer_value_in(configured_layers(), value)
}

/// The layer a catalog *name* stands for in `layers`: a catalog called like a configured
/// layer is that layer. Every other name carries none.
pub fn layer_from_name_in(layers: &[String], name: &str) -> Option<String> {
    layers.iter().find(|layer| layer.as_str() == name).cloned()
}

/// [`layer_from_name_in`] over the configured layer order.
pub fn layer_from_name(name: &str) -> Option<String> {
    layer_from_name_in(configured_layers(), name)
}

/// The layer a `Catalog` object declares: the `stardelt.io/layer` label when that names a
/// layer, else the name convention.
pub fn layer_of_object(object: &serde_json::Value) -> Option<String> {
    let metadata = object.get("metadata");
    let label = metadata
        .and_then(|metadata| metadata.get("labels"))
        .and_then(|labels| labels.get(LAYER_LABEL))
        .and_then(serde_json::Value::as_str);
    let name = metadata
        .and_then(|metadata| metadata.get("name"))
        .and_then(serde_json::Value::as_str);
    label
        .and_then(layer_value)
        .or_else(|| name.and_then(layer_from_name))
}

/// The supervision tier a `Catalog` object declares, with backward-compatible precedence
/// (#4225): `spec.supervision` when it is `sandbox`, `curated` or `production`; else
/// `production` when the legacy `stardelt.io/environment: production` label is set; else
/// `sandbox`. An unknown `spec.supervision` value falls through to the legacy label.
pub fn effective_supervision(object: &serde_json::Value) -> CatalogSupervision {
    match object
        .pointer("/spec/supervision")
        .and_then(serde_json::Value::as_str)
    {
        Some("sandbox") => return CatalogSupervision::Sandbox,
        Some("curated") => return CatalogSupervision::Curated,
        Some("production") => return CatalogSupervision::Production,
        _ => {}
    }
    if environment_of_object(object).is_some() {
        CatalogSupervision::Production
    } else {
        CatalogSupervision::Sandbox
    }
}

/// Whether the caller (`who`) is a member of the catalog owner group (`owner`), as
/// [`caller_is_owner`]. Kept here beside [`group_matches`] so every supervision check uses
/// the same rule; a token whose sign-in omitted its groups is never an owner.
pub(crate) fn caller_is_owner(who: &crate::auth::Identity, owner: Option<&str>) -> bool {
    !who.groups_overage
        && owner.is_some_and(|owner| who.groups.iter().any(|group| group_matches(group, owner)))
}

/// The prefix of a direct-SQL supervision refusal, so [`crate::trino::error_status`] maps it
/// to `403` without changing the execution error type.
pub(crate) const SUPERVISION_REFUSAL_PREFIX: &str = "catalog supervision: ";

/// Refuse direct destructive or schema-breaking SQL against a `production` catalog (#4225):
/// such a statement goes through a proposal approved by an administrator or the catalog
/// owner. `None` when the statement is not schema-breaking or names no production catalog.
pub(crate) async fn direct_sql_refusal(state: &AppState, sql: &str) -> Option<String> {
    if !crate::sql_class::is_schema_breaking(sql) {
        return None;
    }
    let target = crate::sql_class::schema_breaking_target(sql);
    let catalog = target.as_ref().and_then(|t| t.catalog.as_deref())?;
    let (supervision, _) = catalog_supervision_and_owner(state, catalog).await;
    (supervision == CatalogSupervision::Production).then(|| {
        format!(
            "{SUPERVISION_REFUSAL_PREFIX}a destructive or schema-breaking statement on the production catalog {catalog} must be approved as a proposal"
        )
    })
}

/// Whether `who` may not propose or approve a schema-breaking statement on `catalog`: the
/// catalog is `production` and `who` is neither an administrator nor its owner.
pub(crate) async fn supervision_step_refusal(
    state: &AppState,
    who: &crate::auth::Identity,
    catalog: &str,
) -> Option<String> {
    if who.is_admin {
        return None;
    }
    let (supervision, owner) = catalog_supervision_and_owner(state, catalog).await;
    if supervision == CatalogSupervision::Production && !caller_is_owner(who, owner.as_deref()) {
        Some(format!(
            "a destructive or schema-breaking statement on the production catalog {catalog} is proposed only by an administrator or the catalog owner"
        ))
    } else {
        None
    }
}

/// The effective supervision tier and owner group of one `Catalog` resource, read from the
/// cluster. Without a cluster client, a failed read or no such catalog the answer is
/// `(sandbox, None)`.
pub(crate) async fn catalog_supervision_and_owner(
    state: &AppState,
    name: &str,
) -> (CatalogSupervision, Option<String>) {
    let Some(client) = state.kube.clone() else {
        return (CatalogSupervision::Sandbox, None);
    };
    let Ok(Some(object)) = crate::admin_catalogs::catalogs_api(client)
        .get_opt(name)
        .await
    else {
        return (CatalogSupervision::Sandbox, None);
    };
    let Ok(value) = serde_json::to_value(&object) else {
        return (CatalogSupervision::Sandbox, None);
    };
    let owner = value
        .pointer("/spec/owner")
        .and_then(serde_json::Value::as_str)
        .map(str::to_string);
    (effective_supervision(&value), owner)
}

/// The environment a `Catalog` object declares: `production` when `stardelt.io/environment`
/// is exactly that, else `None`.
pub fn environment_of_object(object: &serde_json::Value) -> Option<String> {
    let label = object
        .get("metadata")
        .and_then(|metadata| metadata.get("labels"))
        .and_then(|labels| labels.get(ENVIRONMENT_LABEL))
        .and_then(serde_json::Value::as_str)?;
    (label == "production").then(|| "production".to_string())
}

/// One catalog's layer: the label from [`catalog_layers`] when the resource carries one,
/// else the name convention.
pub fn layer_in(layers: &HashMap<String, String>, name: &str) -> Option<String> {
    layers.get(name).cloned().or_else(|| layer_from_name(name))
}

/// Where a catalog sorts in `layers`: the configured order, then everything without a
/// layer (unknown or `None` → `layers.len()`).
pub fn layer_rank_in(layers: &[String], layer: Option<&str>) -> usize {
    layer
        .and_then(|layer| layers.iter().position(|known| known.as_str() == layer))
        .unwrap_or(layers.len())
}

/// Sort catalogs by [`layer_rank_in`] over `layers`, then by name: the configured layers
/// first, in the given order, then every other catalog alphabetically.
pub fn sort_by_layer_in<T>(
    layers: &[String],
    rows: &mut [T],
    layer: impl Fn(&T) -> Option<&str>,
    name: impl Fn(&T) -> &str,
) {
    rows.sort_by(|a, b| {
        layer_rank_in(layers, layer(a))
            .cmp(&layer_rank_in(layers, layer(b)))
            .then_with(|| name(a).cmp(name(b)))
    });
}

/// Sort catalogs by [`layer_rank_in`] over the configured layer order, then by name: the
/// configured layers first, in the configured order (`NOVA_CATALOG_LAYERS`), then every
/// other catalog alphabetically.
pub fn sort_by_layer<T>(
    rows: &mut [T],
    layer: impl Fn(&T) -> Option<&str>,
    name: impl Fn(&T) -> &str,
) {
    sort_by_layer_in(configured_layers(), rows, layer, name);
}

/// Every catalog's medallion layer, from the `stardelt.io/layer` label on the `Catalog`
/// resources of Nova's namespace: one list per refresh, cached for [`LAYERS_TTL`], caller
/// independent (the layer describes the catalog, not the person).
///
/// The list is read with Nova's own service account — the same `get`/`list` on `catalogs`
/// the administrator page uses. A catalog the list does not cover gets no entry here; the
/// name convention still applies through [`layer_in`]. Without a cluster client — a local
/// run, `dev` mode outside a cluster — there is nothing to read, so only the
/// name convention remains. A list that fails leaves the map empty and is retried after the
/// TTL: a missing label must not fail the catalog list.
pub async fn catalog_layers(state: &AppState) -> HashMap<String, String> {
    catalog_layers_within(state, LAYERS_TTL).await
}

/// [`catalog_layers`] with an explicit TTL. The tests use it instead of waiting a minute;
/// production always passes [`LAYERS_TTL`].
async fn catalog_layers_within(state: &AppState, ttl: Duration) -> HashMap<String, String> {
    let cached = state
        .catalog_layers
        .lock()
        .expect("catalog layers poisoned")
        .as_ref()
        .filter(|(at, _)| at.elapsed() < ttl)
        .map(|(_, layers)| layers.clone());
    if let Some(layers) = cached {
        return layers;
    }

    let mut layers = HashMap::new();
    if let Some(client) = state.kube.clone() {
        match crate::admin_catalogs::catalogs_api(client)
            .list(&kube::api::ListParams::default())
            .await
        {
            Ok(list) => {
                for object in list.items {
                    let name = object.metadata.name.unwrap_or_default();
                    let label = object
                        .metadata
                        .labels
                        .as_ref()
                        .and_then(|labels| labels.get(LAYER_LABEL));
                    let layer = label
                        .and_then(|label| layer_value(label))
                        .or_else(|| layer_from_name(&name));
                    if let Some(layer) = layer {
                        layers.insert(name, layer);
                    }
                }
            }
            // A label is a nicety: the name convention keeps working, and the next request
            // after the TTL asks again instead of caching a failure forever.
            Err(e) => warn!(error = %e, "catalog layer list failed"),
        }
    }
    state
        .catalog_layers
        .lock()
        .expect("catalog layers poisoned")
        .replace((Instant::now(), layers.clone()));
    layers
}

/// The Lakekeeper warehouse id for one catalog name.
///
/// Answers from the map; a miss lists the warehouses once (a new catalog appears without
/// a restart) and refills it, then answers or `NotFound(name)` — a name the catalog does
/// not know, never a stale id, except for a warehouse deleted after it was cached.
pub(crate) async fn warehouse_id_for(
    state: &AppState,
    name: &str,
) -> Result<String, WarehouseError> {
    if let Some(id) = state
        .catalog_ids
        .read()
        .expect("catalog ids poisoned")
        .get(name)
    {
        return Ok(id.clone());
    }
    let warehouses = warehouse_list(state).await?;
    let mut ids = state.catalog_ids.write().expect("catalog ids poisoned");
    for w in warehouses {
        ids.insert(w.name, w.id);
    }
    ids.get(name)
        .cloned()
        .ok_or_else(|| WarehouseError::NotFound(name.to_string()))
}

/// The configured default catalog's warehouse id (`NOVA_WAREHOUSE_NAME`): the dashboard
/// facts and `/api/catalog/warehouse` keep working on it, unchanged.
pub(crate) async fn resolve_warehouse_id(state: &AppState) -> Result<String, WarehouseError> {
    warehouse_id_for(state, &state.warehouse_name).await
}

async fn proxy(state: &AppState, path: String) -> Response {
    let url = format!("{}{}", state.lakekeeper_url, path);
    let mut request = state.http.get(&url);
    match lakekeeper_authorization(state).await {
        Ok(Some(header)) => request = request.header(reqwest::header::AUTHORIZATION, header),
        Ok(None) => {}
        Err(e) => {
            // The token endpoint failed, not the catalog: 502 for the same reason a
            // catalog that does not answer is one. The sentence is fixed text.
            warn!("catalog service token unavailable: {e}");
            return (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response();
        }
    }
    match request.send().await {
        Ok(r) => {
            let status = r.status();
            let body = r.bytes().await.unwrap_or_default();
            if status.is_success() {
                (
                    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                    [("content-type", "application/json")],
                    body,
                )
                    .into_response()
            } else {
                upstream_error(
                    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                    &body,
                )
            }
        }
        Err(e) => {
            // The reqwest error names the Lakekeeper URL it tried; log that and answer
            // a sentence, since every signed-in user sees this body.
            warn!("lakekeeper proxy error: {e}");
            (
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": "the catalog is not answering; try again in a minute"})),
            )
                .into_response()
        }
    }
}

/// GET one catalog path and parse it. The error is the response Nova would have proxied.
#[allow(clippy::result_large_err)]
pub(crate) async fn catalog_json(
    state: &AppState,
    path: String,
) -> Result<serde_json::Value, Response> {
    let url = format!("{}{}", state.lakekeeper_url, path);
    let mut request = state.http.get(&url);
    match lakekeeper_authorization(state).await {
        Ok(Some(header)) => request = request.header(reqwest::header::AUTHORIZATION, header),
        Ok(None) => {}
        Err(e) => {
            warn!("catalog service token unavailable: {e}");
            return Err((
                StatusCode::BAD_GATEWAY,
                Json(serde_json::json!({"error": e.to_string()})),
            )
                .into_response());
        }
    }
    match request.send().await {
        Ok(r) => {
            let status = r.status();
            let body = r.bytes().await.unwrap_or_default();
            if status.is_success() {
                serde_json::from_slice(&body).map_err(|e| {
                    (
                        StatusCode::BAD_GATEWAY,
                        Json(serde_json::json!({"error": format!("the catalog answered invalid JSON: {e}")})),
                    )
                        .into_response()
                })
            } else {
                Err(upstream_error(
                    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY),
                    &body,
                ))
            }
        }
        Err(e) => {
            // As in `proxy`: the reqwest error names the Lakekeeper URL it tried, and every
            // signed-in user sees this body.
            warn!("lakekeeper proxy error: {e}");
            Err((
                StatusCode::BAD_GATEWAY,
                Json(
                    serde_json::json!({"error": "the catalog is not answering; try again in a minute"}),
                ),
            )
                .into_response())
        }
    }
}

/// Names in a `ListTablesResponse`-shaped body (`{"identifiers":[{"name":…}]}`).
fn listed_names(body: &serde_json::Value) -> Vec<String> {
    body["identifiers"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|i| i["name"].as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// One error sentence, the envelope every `/api/` failure uses.
fn sentence(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

/// Lakekeeper answers every failure with the Iceberg envelope
/// `{"error":{"message":…,"type":…,"code":…}}`; Nova's routes answer
/// `{"error":"<sentence>"}` (frontend/src/api.ts::errorText reads only a string).
/// Translate the envelope, and name the one failure a person can act on.
fn upstream_error(status: StatusCode, body: &[u8]) -> Response {
    let envelope: Option<serde_json::Value> = serde_json::from_slice(body).ok();
    let error = envelope.as_ref().and_then(|v| v.get("error"));
    let message = error
        .and_then(|e| e.get("message"))
        .and_then(|m| m.as_str());
    let Some(message) = message else {
        // Not an envelope Nova knows: forward it unchanged, as today.
        return (
            status,
            [("content-type", "application/json")],
            body.to_vec(),
        )
            .into_response();
    };
    let store_down = error.and_then(|e| e.get("type")).and_then(|t| t.as_str())
        == Some("AuthorizationBackendError");
    if store_down {
        return sentence(
            StatusCode::SERVICE_UNAVAILABLE,
            "the permission store is unavailable; the catalog cannot answer reads until it is back",
        );
    }
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

/// The catalogs `caller` may browse, **as the engine shows them to that caller**.
///
/// `SHOW CATALOGS` runs with the caller's own token through `trino::execute_from`, so the
/// platform's permission bridge filters it (stardelt-platform, authz 8/8); Nova only drops
/// the engine's own catalogs ([`HIDDEN_CATALOGS`]) and the operator's Trino-only source
/// catalogs ([`SOURCE_CATALOG_PREFIX`], `src_*`, which have no Lakekeeper warehouse). The
/// answer is cached for 30 s per subject: a grant change shows up within half a minute, and
/// browsing the catalog does not run a statement per click.
///
/// `dev` mode, which has no caller, has one catalog and no permission bridge: the
/// configured warehouse, exactly as before. An unreachable engine is the
/// `Err` string from `execute_from` (502 through [`error_status`]).
pub async fn allowed_catalogs(
    state: &AppState,
    caller: Option<&Principal>,
) -> Result<BTreeSet<String>, String> {
    let Some(caller) = caller else {
        return Ok(BTreeSet::from([state.warehouse_name.clone()]));
    };

    let sub = caller.identity.sub.clone();
    let cached = state
        .catalog_access
        .lock()
        .expect("catalog access poisoned")
        .get(&sub)
        .and_then(|(at, names)| (at.elapsed() < ACCESS_TTL).then(|| names.clone()));
    if let Some(names) = cached {
        return Ok(names);
    }

    // One SHOW CATALOGS per subject at a time: concurrent misses wait on the
    // per-subject async lock, then see the cache the first one filled.
    let gate = {
        let mut inflight = state
            .catalog_access_inflight
            .lock()
            .expect("catalog access inflight poisoned");
        inflight
            .entry(sub.clone())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    };
    let _serial = gate.lock().await;

    // Re-check while holding the per-subject lock.
    let cached = state
        .catalog_access
        .lock()
        .expect("catalog access poisoned")
        .get(&sub)
        .and_then(|(at, names)| (at.elapsed() < ACCESS_TTL).then(|| names.clone()));
    if let Some(names) = cached {
        return Ok(names);
    }

    let result = crate::trino::execute_from(
        state,
        "SHOW CATALOGS".into(),
        Some(caller),
        SOURCE_CATALOG_PROBE,
    )
    .await?;
    let mut allowed = BTreeSet::new();
    for row in &result.rows {
        if let Some(name) = row.first().and_then(serde_json::Value::as_str)
            && !name.is_empty()
            && !HIDDEN_CATALOGS.contains(&name)
            && !name.starts_with(SOURCE_CATALOG_PREFIX)
        {
            allowed.insert(name.to_string());
        }
    }
    state
        .catalog_access
        .lock()
        .expect("catalog access poisoned")
        .insert(sub, (Instant::now(), allowed.clone()));
    Ok(allowed)
}

/// The `Catalog` resource row for one catalog, or `None` without a cluster client or when it
/// cannot be read.
async fn catalog_row(state: &AppState, name: &str) -> Option<admin_catalogs::AdminCatalog> {
    let client = state.kube.clone()?;
    let object = admin_catalogs::catalogs_api(client)
        .get_opt(name)
        .await
        .ok()??;
    let value = serde_json::to_value(&object).ok()?;
    Some(admin_catalogs::row_from_object(&value))
}

/// Whether a catalog is an external read-only one (#71). Without a cluster client or a
/// readable `Catalog` resource the catalog cannot be known to be external, so this is
/// `false` and the ordinary rules apply.
pub(crate) async fn catalog_external_read_only(state: &AppState, name: &str) -> bool {
    catalog_row(state, name)
        .await
        .as_ref()
        .is_some_and(admin_catalogs::is_external_read_only)
}

/// The catalog one request works in, and its Lakekeeper warehouse id.
///
/// `requested` is the route's optional `?catalog=`. The answer is
/// `(catalog name, warehouse id)`; the `Err` is the response to send back: 400 for a name
/// that is not a catalog name, 403 when the caller may not browse it, 404 when no catalog
/// by that name exists, 502/503 when Trino or Lakekeeper does not answer. A catalog the
/// person may not browse is answered 403 and never proxied; the name of a catalog nobody
/// has is 404.
// The `Err` is the ready-made refusal every catalog handler returns, and the signature is
// fixed by the ticket; boxing it at eight call sites would only move the dereference.
#[allow(clippy::result_large_err)]
pub async fn catalog_scope(
    state: &AppState,
    caller: Option<&Principal>,
    requested: Option<&str>,
) -> Result<(String, String), Response> {
    let requested = requested.map(str::trim).filter(|name| !name.is_empty());
    if let Some(name) = requested
        && !valid_catalog(name)
    {
        return Err(sentence(
            StatusCode::BAD_REQUEST,
            "catalog name must be lower-case letters and digits",
        ));
    }

    let allowed = allowed_catalogs(state, caller)
        .await
        .map_err(|e| (error_status(&e), Json(serde_json::json!({ "error": e }))).into_response())?;

    let name = match requested {
        Some(name) => name.to_string(),
        None if allowed.is_empty() => {
            return Err(sentence(StatusCode::FORBIDDEN, NO_CATALOG_SENTENCE));
        }
        None if !allowed.contains(&state.warehouse_name) => {
            // The configured default is not open to this person: the first one that is.
            allowed
                .iter()
                .next()
                .cloned()
                .expect("a non-empty set has a first name")
        }
        None => state.warehouse_name.clone(),
    };

    // An external catalog has no local Lakekeeper warehouse (#71): it still has to be
    // browsable when the engine lists it for this caller.
    let row = catalog_row(state, &name).await;
    let external_read_only = row
        .as_ref()
        .is_some_and(admin_catalogs::is_external_read_only);
    let id = if external_read_only {
        String::new()
    } else {
        // Resolve the id before refusing: a name no catalog knows is 404 and a catalog the
        // person may not browse is 403, whichever group owns it.
        match warehouse_id_for(state, &name).await {
            Ok(id) => id,
            Err(WarehouseError::NotFound(_)) => {
                return Err(sentence(
                    StatusCode::NOT_FOUND,
                    &format!("catalog '{name}' not found"),
                ));
            }
            Err(e) => {
                return Err(sentence(e.status(), &e.to_string()));
            }
        }
    };
    if !allowed.contains(&name) {
        return Err(sentence(
            StatusCode::FORBIDDEN,
            &format!("you cannot browse catalog '{name}'"),
        ));
    }
    Ok((name, id))
}

/// Whether the principal may write (write/create/manage) a catalog: administrators always,
/// except an external catalog is read-only even for them (#71); everyone else through the
/// `Catalog` object's grants for one of their groups.
pub async fn catalog_can_write(
    state: &AppState,
    principal: Option<&Principal>,
    catalog_name: &str,
) -> bool {
    let row = catalog_row(state, catalog_name).await;
    if row
        .as_ref()
        .is_some_and(admin_catalogs::is_external_read_only)
    {
        return false;
    }
    let Some(p) = principal else {
        // No principal: the dev/static mode, where there is nothing to check against.
        return true;
    };
    identity_can_write_row(&p.identity, row.as_ref())
}

/// [`catalog_can_write`] for a caller with an identity but no `Principal` (a stream write's
/// sink pre-flight): administrators always; everyone else through the `Catalog` object's
/// grants for one of their groups.
pub(crate) async fn identity_can_write_catalog(
    state: &AppState,
    who: &crate::auth::Identity,
    catalog_name: &str,
) -> bool {
    let row = catalog_row(state, catalog_name).await;
    identity_can_write_row(who, row.as_ref())
}

fn identity_can_write_row(
    who: &crate::auth::Identity,
    row: Option<&admin_catalogs::AdminCatalog>,
) -> bool {
    if row.is_some_and(admin_catalogs::is_external_read_only) {
        return false;
    }
    if who.is_admin {
        return true;
    }
    let Some(row) = row else {
        return false;
    };
    row.grants.iter().any(|grant| {
        let writes = matches!(grant.verb.as_str(), "write" | "create" | "manage");
        let member = who.groups.iter().any(|pg| group_matches(pg, &grant.group));
        writes && member
    })
}

/// Whether a person's group is the group a grant names: the same string, or the last segment
/// of a directory path (`/org/demo` holds `demo`, #2553).
pub(crate) fn group_matches(person_group: &str, grant_group: &str) -> bool {
    person_group == grant_group || person_group.ends_with(&format!("/{grant_group}"))
}

/// Whether a grant's verb gives `verb`, with the engine's implications (#2553, D1): `write`
/// implies `select`, which implies `browse`; `create` implies `browse`; `manage` adds only
/// `manage`.
fn verb_gives(grant_verb: &str, verb: &str) -> bool {
    grant_verb == verb
        || match grant_verb {
            "write" => matches!(verb, "select" | "browse"),
            "select" => verb == "browse",
            "create" => verb == "browse",
            _ => false,
        }
}

/// What one person may do in one catalog, from the catalog's grants and the person's groups
/// (#2553, D1): `may` in the order browse, select, write, create, manage; `via`, each verb
/// mapped to the groups that give it (directly or by implication); and `writeGrantedTo`, the
/// groups holding `write` or `create`, whoever the person is.
pub(crate) fn access_of(
    groups: &[String],
    grants: &[Value],
) -> (Vec<String>, serde_json::Map<String, Value>, Vec<String>) {
    let mut may: Vec<String> = Vec::new();
    let mut via = serde_json::Map::new();
    for verb in ["browse", "select", "write", "create", "manage"] {
        let mut by: Vec<String> = Vec::new();
        for grant in grants {
            let (Some(group), Some(grant_verb)) = (
                grant.get("group").and_then(Value::as_str),
                grant.get("verb").and_then(Value::as_str),
            ) else {
                continue;
            };
            if !groups.iter().any(|pg| group_matches(pg, group)) {
                continue;
            }
            if verb_gives(grant_verb, verb) && !by.iter().any(|g| g == group) {
                by.push(group.to_string());
            }
        }
        if !by.is_empty() {
            may.push(verb.to_string());
            via.insert(verb.to_string(), serde_json::json!(by));
        }
    }
    let mut write_granted_to: Vec<String> = Vec::new();
    for grant in grants {
        let (Some(group), Some(grant_verb)) = (
            grant.get("group").and_then(Value::as_str),
            grant.get("verb").and_then(Value::as_str),
        ) else {
            continue;
        };
        if matches!(grant_verb, "write" | "create") && !write_granted_to.iter().any(|g| g == group)
        {
            write_granted_to.push(group.to_string());
        }
    }
    (may, via, write_granted_to)
}

/// The caller's first writable catalog, never `warehouse` for a non-administrator
/// (platform#495: it is the platform's technical catalog).
pub async fn first_writable_catalog(
    state: &AppState,
    principal: Option<&Principal>,
) -> Option<String> {
    let allowed = allowed_catalogs(state, principal).await.ok()?;
    let is_admin = principal.map(|p| p.identity.is_admin).unwrap_or(false);
    for name in &allowed {
        if name == "warehouse" && !is_admin {
            continue;
        }
        if catalog_can_write(state, principal, name).await {
            return Some(name.clone());
        }
    }
    None
}

#[utoipa::path(
    get,
    operation_id = "catalogs_list",
    path = "/api/catalog/catalogs",
    tag = "public",
    description = "The catalogs the caller may browse, each with its Lakekeeper warehouse id and its medallion layer when it has one, plus the catalog a request without `?catalog=` uses. Its `owner` is `spec.owner` of the catalog's `Catalog` resource and `description` is `spec.description` (null without a resource); `grants` is `spec.grants` in declared order — one group and one verb (`browse`, `select`, `write`, `create`, `manage`) each — and empty when the catalog declares none, so a member can see whose data it is and which groups may read or write it; `managedAccess` is `spec.managedAccess` of the catalog's `Catalog` resource (false without a resource), and `managedBy` is the GitOps tool that owns the resource (absent when Nova is the only writer); `canEditGrants` says whether the caller may use `PUT /api/catalogs/{name}/grants` as the catalog's owner group (a resource is present, the catalog is not external, `managedAccess` is false, Nova owns it and the caller is a member of `spec.owner` or the dev-mode operator); `adminGroup`, `resourceVersion`, `generation`, `observedGeneration` and `conditions` are the group whose grants only administrators may change (`NOVA_OIDC_ADMIN_GROUP`, default `stardelt-admins`; absent when no group is configured or the group mechanism is turned off), `metadata.resourceVersion`, `metadata.generation`, `status.observedGeneration` and `status.conditions` of the resource, present only when `canEditGrants` is true (so an owner can poll until the access-sync job has applied a grant change; the owner group's own grants and `write`/`create`/`manage` are locked separately); `tags` is `spec.tags` of the `Catalog` resource in declared order, empty when the catalog declares none. The order is the configured layer order (`NOVA_CATALOG_LAYERS`) first (in that order), then the rest alphabetically; `layer` is `stardelt.io/layer` from the catalog's `Catalog` resource, else the catalog's own name when that is a configured layer, and absent otherwise; `layers` is the configured layer order (`NOVA_CATALOG_LAYERS`), empty when layers are off; `environment` is `production` when the resource carries `stardelt.io/environment: production`, and absent otherwise. The list is what the engine's `SHOW CATALOGS` shows the caller (through the caller's own token), minus the engine's own catalogs (`system`, `information_schema`, `memory`, `tpch`, `tpcds`, `jmx`) and the operator's Trino-only `src_*` source catalogs (which have no Lakekeeper warehouse); it is cached for 30 s (the layer for 60 s; the owner and grants are read on every request). Every other `/api/catalog/*` route takes the same `?catalog=`; a catalog the caller may not browse answers 403 there and is never proxied. Empty when no catalog is open to the caller.",
    responses(
        (status = 200, description = "The browsable catalogs and the default one", body = CatalogsResponse),
        (status = 502, description = "The query engine or the catalog is not reachable", body = crate::openapi::ErrorResponse),
        (status = 503, description = "A catalog the engine lists has no warehouse", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn list_catalogs(
    State(s): State<Arc<AppState>>,
    caller: Option<axum::Extension<auth::Principal>>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let allowed = match allowed_catalogs(&s, caller).await {
        Ok(allowed) => allowed,
        Err(e) => {
            return (error_status(&e), Json(serde_json::json!({ "error": e }))).into_response();
        }
    };
    let layers = catalog_layers(&s).await;
    // Who owns a catalog and which groups may use it (stardelt-nova#577): one list of
    // `Catalog` resources per request, read with Nova's own service account like the
    // layers. Not cached, because a grant added in the company's sign-in provider is
    // what a person has just been told about. A list that fails leaves the map empty:
    // the owner line is a nicety, the catalog list is not.
    let mut access: HashMap<String, admin_catalogs::AdminCatalog> = HashMap::new();
    if let Some(client) = s.kube.clone() {
        match admin_catalogs::catalogs_api(client)
            .list(&kube::api::ListParams::default())
            .await
        {
            Ok(list) => {
                for object in list.items {
                    let row = admin_catalogs::row_from_object(
                        &serde_json::to_value(&object).unwrap_or_default(),
                    );
                    access.insert(row.name.clone(), row);
                }
            }
            Err(e) => warn!(error = %e, "catalog access list failed"),
        }
    }
    let mut catalogs = Vec::with_capacity(allowed.len());
    for name in allowed {
        let entry = access.get(&name);
        let source = entry
            .map(|row| row.source.clone())
            .unwrap_or_else(|| "internal".to_string());
        let id = if source == "external" {
            // An external catalog has no local Lakekeeper warehouse (#71).
            String::new()
        } else {
            match warehouse_id_for(&s, &name).await {
                Ok(id) => id,
                Err(e) => {
                    return (
                        e.status(),
                        Json(serde_json::json!({"error": e.to_string()})),
                    )
                        .into_response();
                }
            }
        };
        let layer = layer_in(&layers, &name);
        let can_write = catalog_can_write(&s, caller, &name).await;
        let managed_access = entry.map(|row| row.managed_access).unwrap_or(false);
        let managed_by = entry.and_then(|row| row.managed_by.clone());
        let owner = entry.and_then(|row| row.owner.clone());
        let description = entry.and_then(|row| row.description.clone());
        let grants = entry.map(|row| row.grants.clone()).unwrap_or_default();
        let tags = entry.map(|row| row.tags.clone()).unwrap_or_default();
        let can_edit_grants = entry.is_some()
            && source != "external"
            && !managed_access
            && managed_by.is_none()
            && owner.as_deref().is_some_and(|owner| {
                s.auth_dev
                    || caller.is_some_and(|caller| {
                        !caller.identity.groups_overage
                            && caller
                                .identity
                                .groups
                                .iter()
                                .any(|group| crate::catalog::group_matches(group, owner))
                    })
            });
        // Internal resource metadata and the polling fields are only for the caller who
        // may edit the grants; every other member sees the owner-facing fields above.
        let (admin_group, resource_version, generation, observed_generation, conditions) =
            if can_edit_grants {
                (
                    crate::admin_catalogs::admin_group(&s),
                    entry.and_then(|row| row.resource_version.clone()),
                    entry.and_then(|row| row.generation),
                    entry.and_then(|row| row.observed_generation),
                    entry.map(|row| row.conditions.clone()).unwrap_or_default(),
                )
            } else {
                (None, None, None, None, Vec::new())
            };
        let external =
            entry
                .and_then(|row| row.external.as_ref())
                .map(|external| CatalogExternalInfo {
                    read_only: external.read_only,
                    environment: external.environment.clone(),
                });
        catalogs.push(CatalogInfo {
            name,
            id,
            layer,
            environment: entry.and_then(|row| row.environment.clone()),
            supervision: Some(
                entry
                    .and_then(|row| row.supervision.clone())
                    .unwrap_or_else(|| CatalogSupervision::Sandbox.as_str().to_string()),
            ),
            source,
            external,
            can_write,
            managed_access,
            can_edit_grants,
            admin_group,
            resource_version,
            managed_by,
            generation,
            observed_generation,
            conditions,
            owner,
            description,
            grants,
            tags,
            maintenance: entry.and_then(|row| row.maintenance.clone()),
        });
    }
    // The engine answers alphabetically; the medallion layers come first here.
    sort_by_layer(
        &mut catalogs,
        |catalog| catalog.layer.as_deref(),
        |catalog| catalog.name.as_str(),
    );
    let default = if catalogs.iter().any(|c| c.name == s.warehouse_name) {
        s.warehouse_name.clone()
    } else {
        catalogs
            .first()
            .map(|c| c.name.clone())
            .unwrap_or_else(|| s.warehouse_name.clone())
    };
    (
        [(axum::http::header::CACHE_CONTROL, "no-store")],
        Json(CatalogsResponse {
            catalogs,
            default,
            layers: configured_layers().to_vec(),
        }),
    )
        .into_response()
}

#[utoipa::path(
    get,
    path = "/api/catalog/warehouse",
    tag = "public",
    description = "The resolved warehouse name and id.",
    responses(
        (status = 200, description = "Warehouse name and id", body = WarehouseInfo),
        (status = 502, description = "The catalog is not reachable", body = crate::openapi::ErrorResponse),
        (status = 503, description = "The configured warehouse does not exist", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn warehouse_info(State(s): State<Arc<AppState>>) -> Response {
    match resolve_warehouse_id(&s).await {
        Ok(id) => Json(serde_json::json!({ "name": s.warehouse_name, "id": id })).into_response(),
        Err(e) => (
            e.status(),
            Json(serde_json::json!({"error": e.to_string()})),
        )
            .into_response(),
    }
}

#[utoipa::path(
    get,
    operation_id = "namespaces_list",
    path = "/api/catalog/namespaces",
    tag = "public",
    description = "List one catalog's namespaces (schemas). Each namespace is a list of levels. `?catalog=` picks the catalog; omitted, the default one is used. A catalog the caller may not browse answers 403, a name no catalog knows 404.",
    params(CatalogParam),
    responses(
        (status = 200, description = "Namespaces in the catalog", body = NamespacesResponse),
        (status = 400, description = "The catalog name is not lower-case letters and digits", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not browse that catalog", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog or the engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 503, description = "The configured warehouse does not exist", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn list_namespaces(
    State(s): State<Arc<AppState>>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (_, id) = match catalog_scope(&s, caller, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    proxy(&s, format!("/catalog/v1/{id}/namespaces")).await
}

#[utoipa::path(
    post,
    operation_id = "namespaces_create",
    path = "/api/catalog/namespaces",
    tag = "internal",
    description = "Create a schema in one catalog via Trino (`CREATE SCHEMA IF NOT EXISTS`). `?catalog=` picks the catalog; omitted, the default one is used. UI-only for now: not promised stable.",
    params(CatalogParam),
    request_body = CreateNamespaceRequest,
    responses(
        (status = 200, description = "The created schema name", body = CreateNamespaceResponse),
        (status = 400, description = "Missing name, invalid catalog name, or the engine refused it", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not browse that catalog", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The query engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn create_namespace(
    State(s): State<Arc<AppState>>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
    // The body extractor has to be last: axum consumes the request for it.
    ApiJson(req): ApiJson<CreateNamespaceRequest>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (catalog, _) = match catalog_scope(&s, caller, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    if catalog_external_read_only(&s, &catalog).await {
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": format!("catalog '{catalog}' is external and read-only: schemas cannot be created in it")
            })),
        )
            .into_response();
    }
    let ns = req.namespace.trim();
    if ns.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({"error": "namespace is required"})),
        )
            .into_response();
    }
    let sql = format!(
        "CREATE SCHEMA IF NOT EXISTS {}.{}",
        data::quote_ident(&catalog),
        data::quote_ident(ns)
    );
    match crate::trino::execute(&s, sql, caller).await {
        Ok(_) => Json(serde_json::json!({ "namespace": ns })).into_response(),
        Err(e) => (error_status(&e), Json(serde_json::json!({"error": e}))).into_response(),
    }
}

#[utoipa::path(
    get,
    operation_id = "tables_list",
    path = "/api/catalog/namespaces/{ns}/tables",
    tag = "public",
    description = "List tables in one namespace of one catalog. `?catalog=` picks the catalog; omitted, the default one is used.",
    params(
        ("ns" = String, Path, description = "Namespace (schema) name"),
        CatalogParam,
    ),
    responses(
        (status = 200, description = "Table identifiers in the namespace", body = TablesResponse),
        (status = 400, description = "The name is not a single path segment, or the catalog name is invalid", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not browse that catalog", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog or the engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn list_tables(
    State(s): State<Arc<AppState>>,
    Path(ns): Path<String>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (_, id) = match catalog_scope(&s, caller, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let Some(ns) = path_segment(&ns) else {
        return bad_segment(&ns);
    };
    let tables = match catalog_json(&s, format!("/catalog/v1/{id}/namespaces/{ns}/tables")).await {
        Ok(tables) => tables,
        Err(response) => return response,
    };
    // A catalog that does not serve the views endpoint (or denies it) still lists its tables:
    // the kind must never be the reason a listing fails.
    let views = catalog_json(&s, format!("/catalog/v1/{id}/namespaces/{ns}/views"))
        .await
        .unwrap_or(serde_json::Value::Null);
    let mut identifiers: Vec<TableIdentifier> = listed_names(&tables)
        .into_iter()
        .map(|name| TableIdentifier {
            namespace: vec![ns.clone()],
            name,
            kind: "table".into(),
        })
        .collect();
    identifiers.extend(
        listed_names(&views)
            .into_iter()
            .map(|name| TableIdentifier {
                namespace: vec![ns.clone()],
                name,
                kind: "view".into(),
            }),
    );
    identifiers.sort_by(|a, b| a.name.cmp(&b.name));
    Json(TablesResponse { identifiers }).into_response()
}

/// A table's metadata as a page or an agent may see it: no storage credential.
///
/// Lakekeeper's `loadTable` answer carries `config` and `storage-credentials` when the
/// warehouse vends (bronze/silver/gold do). Vending exists so a session reaches the object
/// store itself; Nova's route answers a page and the `catalog_describe` tool, and neither may
/// hold a key (agent-access.md T5). Everything else — `metadata`, `metadata-location`, and
/// any field a later catalog adds — passes through.
fn strip_storage_credentials(body: &mut serde_json::Value) {
    if let Some(object) = body.as_object_mut() {
        object.remove("config");
        object.remove("storage-credentials");
    }
}

#[utoipa::path(
    get,
    path = "/api/catalog/tables/{ns}/{tbl}",
    tag = "public",
    description = "Iceberg metadata for one table (metadata location plus the metadata document). `?catalog=` picks the catalog; omitted, the default one is used.",
    params(
        ("ns" = String, Path, description = "Namespace (schema) name"),
        ("tbl" = String, Path, description = "Table name"),
        CatalogParam,
    ),
    responses(
        (status = 200, description = "The table metadata document", body = TableMetadataResponse),
        (status = 400, description = "A name is not a single path segment, or the catalog name is invalid", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not browse that catalog", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog or no such table", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog or the engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn table_metadata(
    State(s): State<Arc<AppState>>,
    Path((ns, tbl)): Path<(String, String)>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (_, id) = match catalog_scope(&s, caller, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    let (Some(ns), Some(tbl)) = (path_segment(&ns), path_segment(&tbl)) else {
        return bad_segment(&format!("{ns}.{tbl}"));
    };
    match catalog_json(&s, format!("/catalog/v1/{id}/namespaces/{ns}/tables/{tbl}")).await {
        Ok(mut body) => {
            strip_storage_credentials(&mut body);
            Json(body).into_response()
        }
        Err(response) => response,
    }
}

/// The last 100 snapshots of a table, newest first (Trino 480 Iceberg syntax).
/// Names go through `quote_ident` only — never interpolated raw.
fn history_sql(catalog: &str, ns: &str, tbl: &str) -> String {
    format!(
        "SELECT committed_at, snapshot_id, parent_id, operation, summary FROM {}.{}.{} ORDER BY committed_at DESC LIMIT 100",
        crate::data::quote_ident(catalog),
        crate::data::quote_ident(ns),
        crate::data::quote_ident(&format!("{tbl}$snapshots")),
    )
}

/// Move the table's current pointer to an earlier snapshot. The snapshot id is
/// an `i64`, so it is interpolated as an integer — never as a quoted string.
fn rollback_sql(catalog: &str, ns: &str, tbl: &str, snapshot_id: i64) -> String {
    format!(
        "ALTER TABLE {}.{}.{} EXECUTE rollback_to_snapshot({snapshot_id})",
        crate::data::quote_ident(catalog),
        crate::data::quote_ident(ns),
        crate::data::quote_ident(tbl),
    )
}

/// Accept the snapshot id as a JSON number or as a string of digits.
///
/// Iceberg snapshot ids are 64-bit (e.g. `5972469351597084165`), past JS's
/// `Number.MAX_SAFE_INTEGER`. The History tab therefore keeps them as strings
/// end-to-end (see `stringify_snapshot_ids`): a UI that parsed them as numbers
/// would roll back to a rounded id Trino does not know. A string is parsed
/// here and still interpolated as an integer — never as SQL text.
fn deserialize_snapshot_id<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::{Error, Unexpected};
    struct Visit;
    impl serde::de::Visitor<'_> for Visit {
        type Value = i64;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a snapshot id as an integer or a string of digits")
        }
        fn visit_i64<E: Error>(self, v: i64) -> Result<i64, E> {
            Ok(v)
        }
        fn visit_u64<E: Error>(self, v: u64) -> Result<i64, E> {
            i64::try_from(v).map_err(|_| Error::invalid_value(Unexpected::Unsigned(v), &self))
        }
        fn visit_str<E: Error>(self, v: &str) -> Result<i64, E> {
            v.parse::<i64>()
                .map_err(|_| Error::invalid_value(Unexpected::Str(v), &self))
        }
    }
    deserializer.deserialize_any(Visit)
}

#[derive(Deserialize, utoipa::ToSchema)]
pub struct RollbackRequest {
    /// The snapshot to return to, as a string of digits (an Iceberg id has 64 bits; a JSON
    /// number is accepted too but a browser rounds it).
    #[serde(deserialize_with = "deserialize_snapshot_id")]
    #[schema(value_type = String)]
    pub snapshot_id: i64,
}

/// Render `snapshot_id`/`parent_id` as strings so the JSON keeps all 64 bits.
///
/// `serde_json` holds the full `i64` from Trino, but `JSON.parse` in the
/// browser rounds past 2^53 — and a rounded id rolls back to
/// `Cannot roll back to unknown snapshot id`. Strings survive intact; the
/// History tab validates the digits before using them as an integer literal.
fn stringify_snapshot_ids(mut r: crate::trino::QueryResult) -> crate::trino::QueryResult {
    let mut snap = None;
    let mut parent = None;
    for (i, c) in r.columns.iter().enumerate() {
        if c.name == "snapshot_id" && snap.is_none() {
            snap = Some(i);
        } else if c.name == "parent_id" && parent.is_none() {
            parent = Some(i);
        }
    }
    for row in r.rows.iter_mut() {
        for idx in [snap, parent].into_iter().flatten() {
            if let Some(cell) = row.get_mut(idx)
                && let serde_json::Value::Number(n) = &*cell
            {
                *cell = serde_json::Value::String(n.to_string());
            }
        }
    }
    r
}

#[utoipa::path(
    get,
    operation_id = "table_history",
    path = "/api/catalog/tables/{ns}/{tbl}/history",
    tag = "public",
    description = "The table's last 100 snapshots, newest first: `committed_at`, `snapshot_id`, `parent_id`, `operation`, `summary`. Snapshot and parent ids are strings so that all 64 bits survive JSON in a browser.",
    params(
        ("ns" = String, Path, description = "Namespace (schema) name"),
        ("tbl" = String, Path, description = "Table name"),
        CatalogParam,
    ),
    responses(
        (status = 200, description = "One row per snapshot", body = crate::trino::QueryResult),
        (status = 400, description = "A name is not a single path segment, or the engine refused the statement", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not browse that catalog", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog or the engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn table_history(
    State(s): State<Arc<AppState>>,
    Path((ns, tbl)): Path<(String, String)>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
) -> Response {
    let caller = caller.as_ref().map(|c| &c.0);
    let (catalog, _) = match catalog_scope(&s, caller, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    if path_segment(&ns).is_none() || path_segment(&tbl).is_none() {
        return bad_segment(&format!("{ns}.{tbl}"));
    }
    match crate::trino::execute(&s, history_sql(&catalog, &ns, &tbl), caller).await {
        Ok(r) => Json(stringify_snapshot_ids(r)).into_response(),
        Err(e) => (error_status(&e), Json(serde_json::json!({"error": e}))).into_response(),
    }
}

#[utoipa::path(
    post,
    operation_id = "table_rollback",
    path = "/api/catalog/tables/{ns}/{tbl}/rollback",
    tag = "public",
    description = "Move the table's current pointer back to an earlier snapshot (`ALTER TABLE … EXECUTE rollback_to_snapshot`), run as the caller, so the engine's permissions decide. Nothing is deleted: the newer snapshots stay until they are expired. Only the catalog owner group or an administrator may roll back; others are refused with that sentence before the engine is called.",
    params(
        ("ns" = String, Path, description = "Namespace (schema) name"),
        ("tbl" = String, Path, description = "Table name"),
        CatalogParam,
    ),
    request_body = RollbackRequest,
    responses(
        (status = 200, description = "The engine's answer to the statement", body = crate::trino::QueryResult),
        (status = 400, description = "A name or the body is not valid, the snapshot is unknown, or the engine refused the statement", body = crate::openapi::ErrorResponse),
        (status = 403, description = "Only the catalog owner group or administrators may roll back", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such catalog", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The catalog or the engine is not reachable", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub async fn table_rollback(
    State(s): State<Arc<AppState>>,
    Path((ns, tbl)): Path<(String, String)>,
    Query(q): Query<CatalogParam>,
    caller: Option<axum::Extension<auth::Principal>>,
    ApiJson(req): ApiJson<RollbackRequest>,
) -> Response {
    let caller_ref = caller.as_ref().map(|c| &c.0);
    let who = catalog_docs::caller_identity(&s, caller_ref);
    let (catalog, _) = match catalog_scope(&s, caller_ref, q.catalog.as_deref()).await {
        Ok(scope) => scope,
        Err(response) => return response,
    };
    if path_segment(&ns).is_none() || path_segment(&tbl).is_none() {
        return bad_segment(&format!("{ns}.{tbl}"));
    }

    let row = catalog_row(&s, &catalog).await;
    let catalog_owner = row.as_ref().and_then(|row| row.owner.clone());
    let external_read_only = row
        .as_ref()
        .is_some_and(crate::admin_catalogs::is_external_read_only);

    if !catalog_docs::may_rollback(&who, external_read_only, catalog_owner.as_deref()) {
        let rule = catalog_docs::rollback_rule(&who, external_read_only, catalog_owner.as_deref());
        return (
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({"error": rule})),
        )
            .into_response();
    }

    match crate::trino::execute(
        &s,
        rollback_sql(&catalog, &ns, &tbl, req.snapshot_id),
        caller_ref,
    )
    .await
    {
        Ok(r) => Json(r).into_response(),
        Err(e) => (error_status(&e), Json(serde_json::json!({"error": e}))).into_response(),
    }
}

/// Percent-encode one URL path segment for the Lakekeeper proxy. Axum has already
/// decoded the request path, so a namespace like `a%2F..%2Fb` arrives as `a/../b`;
/// interpolated raw, the URL parser would collapse the dot segments and send the GET
/// to another Lakekeeper endpoint. Encoding keeps it one segment; a bare `.` or `..`
/// (which parsers collapse even when encoded as unreserved characters) or an empty
/// segment is refused.
pub(crate) fn path_segment(raw: &str) -> Option<String> {
    if raw.is_empty() || raw == "." || raw == ".." {
        return None;
    }
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    Some(out)
}

fn bad_segment(what: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(serde_json::json!({"error": format!("invalid name '{what}'")})),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeSet, HashMap};
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{
        Extension, Router,
        http::HeaderMap,
        routing::{get, post},
    };
    use serde_json::{Value, json};

    use super::*;

    // -----------------------------------------------------------------------
    // Fakes: one Trino that answers `SHOW CATALOGS` per person, one Lakekeeper
    // -----------------------------------------------------------------------

    /// Answers `SHOW CATALOGS` with the named person's catalogs, as the permission
    /// bridge does: `X-Trino-User` is the display name (`trino::upstream_headers`).
    #[derive(Clone, Default)]
    struct FakeTrino {
        by_user: HashMap<String, Vec<String>>,
        /// bearer token -> person key: with a forwarded token the engine sees only
        /// the Authorization header (platform#311/#259).
        tokens: HashMap<String, String>,
        calls: Arc<AtomicUsize>,
        sources: Arc<std::sync::Mutex<Vec<String>>>,
        delay: Option<std::time::Duration>,
    }

    async fn show_catalogs(State(fake): State<FakeTrino>, headers: HeaderMap) -> Json<Value> {
        fake.calls.fetch_add(1, Ordering::SeqCst);
        let source = headers
            .get("x-trino-source")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        fake.sources.lock().expect("sources poisoned").push(source);
        let user = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer "))
            .and_then(|token| fake.tokens.get(token).cloned())
            .or_else(|| {
                headers
                    .get("x-trino-user")
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_string)
            })
            .unwrap_or_default();
        if let Some(delay) = fake.delay {
            tokio::time::sleep(delay).await;
        }
        let rows: Vec<Value> = fake
            .by_user
            .get(&user)
            .map(|names| names.iter().map(|name| json!([name])).collect())
            .unwrap_or_default();
        Json(json!({
            "id": "query_1",
            "columns": [{"name": "Catalog", "type": "varchar"}],
            "data": rows,
            "stats": { "state": "FINISHED" }
        }))
    }

    async fn fake_trino_detailed(
        by_user: &[(&str, &[&str])],
        delay: Option<std::time::Duration>,
    ) -> (String, FakeTrino) {
        let fake = FakeTrino {
            by_user: by_user
                .iter()
                .map(|(user, names)| {
                    (
                        user.to_string(),
                        names.iter().map(|name| name.to_string()).collect(),
                    )
                })
                .collect(),
            tokens: by_user
                .iter()
                .map(|(user, _)| (format!("token-{user}"), user.to_string()))
                .collect(),
            calls: Arc::new(AtomicUsize::new(0)),
            sources: Arc::new(std::sync::Mutex::new(Vec::new())),
            delay,
        };
        let shared = fake.clone();
        let app = Router::new()
            .route("/v1/statement", post(show_catalogs))
            .with_state(shared);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), fake)
    }

    async fn fake_trino(by_user: &[(&str, &[&str])]) -> (String, Arc<AtomicUsize>) {
        let (url, fake) = fake_trino_detailed(by_user, None).await;
        (url, fake.calls)
    }

    /// The four warehouses the platform seeds (`stardelt-platform` #309).
    async fn fake_lakekeeper() -> String {
        fake_lakekeeper_names(&["warehouse", "finance", "product", "sandbox"]).await
    }

    /// One Lakekeeper warehouse per name, so the layer tests can list any catalog.
    async fn fake_lakekeeper_names(names: &[&str]) -> String {
        let warehouses: Vec<Value> = names
            .iter()
            .map(|name| json!({"id": format!("wid-{name}"), "name": name}))
            .collect();
        let app = Router::new().route(
            "/management/v1/warehouse",
            get(move || {
                let warehouses = warehouses.clone();
                async move { Json(json!({ "warehouses": warehouses })) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    async fn fake_lakekeeper_namespace_error(status_code: StatusCode, body: Value) -> String {
        let app = Router::new().route(
            "/catalog/v1/wid-warehouse/namespaces",
            get(move || {
                let body = body.clone();
                async move { (status_code, Json(body)) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    async fn fake_lakekeeper_tables_and_views(include_views: bool) -> String {
        let app = Router::new()
            .route(
                "/management/v1/warehouse",
                get(|| async {
                    Json(json!({
                        "warehouses": [{"id": "wid-warehouse", "name": "warehouse"}]
                    }))
                }),
            )
            .route(
                "/catalog/v1/wid-warehouse/namespaces/sales/tables",
                get(|| async {
                    Json(json!({
                        "identifiers": [{"namespace": ["sales"], "name": "orders"}]
                    }))
                }),
            );
        let app = if include_views {
            app.route(
                "/catalog/v1/wid-warehouse/namespaces/sales/views",
                get(|| async {
                    Json(json!({
                        "identifiers": [{"namespace": ["sales"], "name": "orders_view"}]
                    }))
                }),
            )
        } else {
            app
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    /// A Lakekeeper that lists one warehouse (`bronze`) and answers `loadTable` for
    /// `shop.customers` with the vended credential fields, as a `sts-enabled` warehouse does.
    async fn fake_lakekeeper_bronze_table() -> String {
        let app = Router::new()
            .route(
                "/management/v1/warehouse",
                get(|| async {
                    Json(json!({
                        "warehouses": [{"id": "wid-bronze", "name": "bronze"}]
                    }))
                }),
            )
            .route(
                "/catalog/v1/wid-bronze/namespaces/shop/tables/customers",
                get(|| async {
                    Json(json!({
                        "metadata": {"current-schema-id": 0},
                        "metadata-location": "s3://warehouse/bronze/shop/customers/metadata/v1",
                        "config": {
                            "s3.access-key-id": "AKIA-test",
                            "s3.secret-access-key": "secret-test"
                        },
                        "storage-credentials": [{"prefix": "s3://warehouse/bronze/shop/customers/"}]
                    }))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn the_table_answer_carries_no_storage_credential() {
        let (trino, _) = fake_trino(&[("ada", &["bronze"])]).await;
        let lakekeeper = fake_lakekeeper_bronze_table().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let response = table_metadata(
            State(state),
            axum::extract::Path(("shop".to_string(), "customers".to_string())),
            axum::extract::Query(CatalogParam {
                catalog: Some("bronze".into()),
            }),
            Some(Extension(person("ada"))),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let text = String::from_utf8_lossy(&bytes).to_string();
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        // The page's half survives.
        assert_eq!(
            body["metadata-location"],
            json!("s3://warehouse/bronze/shop/customers/metadata/v1")
        );
        assert_eq!(body["metadata"], json!({"current-schema-id": 0}));
        // The credential's half is gone, by key and by text.
        assert!(body.get("config").is_none(), "{body}");
        assert!(body.get("storage-credentials").is_none(), "{body}");
        assert!(!text.contains("AKIA-test"), "{text}");
        assert!(!text.contains("secret-test"), "{text}");
    }

    #[tokio::test]
    async fn an_unreachable_catalog_is_a_sentence_not_its_address() {
        // Nothing answers: `catalog_json`'s transport arm, which `table_metadata` now uses.
        let state = crate::router_tests::catalog_scope_test_state(
            "http://127.0.0.1:1",
            "http://127.0.0.1:1",
        );
        let response = catalog_json(
            &state,
            "/catalog/v1/wid-bronze/namespaces/shop/tables/customers".into(),
        )
        .await
        .expect_err("nothing answers");
        let (status, sentence) = error_sentence(response).await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(
            sentence,
            "the catalog is not answering; try again in a minute"
        );
    }

    #[tokio::test]
    async fn the_table_list_marks_views() {
        let (trino, _) = fake_trino(&[("ada", &["warehouse"])]).await;
        let lakekeeper = fake_lakekeeper_tables_and_views(true).await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let ada = person("ada");
        let response = list_tables(
            axum::extract::State(state),
            axum::extract::Path("sales".into()),
            axum::extract::Query(CatalogParam {
                catalog: Some("warehouse".into()),
            }),
            Some(Extension(ada)),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let identifiers = body["identifiers"].as_array().expect("identifiers");
        assert_eq!(identifiers.len(), 2);
        assert_eq!(identifiers[0]["name"], "orders");
        assert_eq!(identifiers[0]["kind"], "table");
        assert_eq!(identifiers[1]["name"], "orders_view");
        assert_eq!(identifiers[1]["kind"], "view");
    }

    #[tokio::test]
    async fn a_catalog_without_views_still_lists_tables() {
        let (trino, _) = fake_trino(&[("ada", &["warehouse"])]).await;
        let lakekeeper = fake_lakekeeper_tables_and_views(false).await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let ada = person("ada");
        let response = list_tables(
            axum::extract::State(state),
            axum::extract::Path("sales".into()),
            axum::extract::Query(CatalogParam {
                catalog: Some("warehouse".into()),
            }),
            Some(Extension(ada)),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let identifiers = body["identifiers"].as_array().expect("identifiers");
        assert_eq!(identifiers.len(), 1);
        assert_eq!(identifiers[0]["name"], "orders");
        assert_eq!(identifiers[0]["kind"], "table");
    }

    /// A `Catalog` object as the API server hands it over: a name, and optionally the
    /// `stardelt.io/layer` label.
    fn catalog_object(name: &str, label: Option<&str>) -> Value {
        let mut object = json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": name }
        });
        if let Some(label) = label {
            object["metadata"]["labels"] = json!({ "stardelt.io/layer": label });
        }
        object
    }

    /// An API server that answers one `Catalog` list and counts the calls, so the layer
    /// cache's "one list per refresh" is observable (`cache_ttl`).
    mod fake_catalog_api {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::{
            Json, Router,
            extract::{Path, State},
            http::StatusCode,
            routing::get,
        };
        use serde_json::{Value, json};

        #[derive(Default)]
        pub struct Fake {
            pub items: Vec<Value>,
            pub lists: AtomicUsize,
        }

        async fn list(State(fake): State<Arc<Fake>>) -> Json<Value> {
            fake.lists.fetch_add(1, Ordering::SeqCst);
            Json(json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "CatalogList",
                "metadata": { "resourceVersion": "1" },
                "items": fake.items,
            }))
        }

        async fn one(
            State(fake): State<Arc<Fake>>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            fake.items
                .iter()
                .find(|item| item["metadata"]["name"] == name.as_str())
                .cloned()
                .map(Json)
                .ok_or_else(|| {
                    (
                        StatusCode::NOT_FOUND,
                        Json(json!({
                            "kind": "Status",
                            "apiVersion": "v1",
                            "status": "Failure",
                            "message": format!("catalogs.stardelt.io \"{name}\" not found"),
                            "reason": "NotFound",
                            "code": 404
                        })),
                    )
                })
        }

        pub async fn start(items: Vec<Value>) -> (kube::Client, Arc<Fake>) {
            let fake = Arc::new(Fake {
                items,
                ..Fake::default()
            });
            let app = Router::new()
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs",
                    get(list),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs/{name}",
                    get(one),
                )
                .with_state(Arc::clone(&fake));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let url = format!("http://{addr}").parse().unwrap();
            let client =
                kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API");
            (client, fake)
        }
    }

    /// The freshly built test state, owned, so one field can be changed.
    fn own_state(state: Arc<AppState>) -> AppState {
        Arc::try_unwrap(state).unwrap_or_else(|_| panic!("a fresh state"))
    }

    /// A state that talks to the fakes and has a cluster client: the catalog list reads
    /// its layers from `Catalog` objects.
    fn state_with_catalogs(trino: &str, lakekeeper: &str, kube: kube::Client) -> Arc<AppState> {
        let mut state = own_state(crate::router_tests::catalog_scope_test_state(
            trino, lakekeeper,
        ));
        state.kube = Some(kube);
        Arc::new(state)
    }

    async fn json_body(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json")
    }

    fn person(name: &str) -> Principal {
        Principal {
            identity: crate::auth::Identity {
                sub: name.into(),
                display_name: name.into(),
                email: None,
                name: None,
                groups: Vec::new(),
                roles: Vec::new(),
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: Some(crate::auth::Secret::new(format!("token-{name}"))),
            client_id: None,
        }
    }

    async fn error_sentence(response: Response) -> (StatusCode, String) {
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value: Value = serde_json::from_slice(&bytes).expect("json");
        (
            status,
            value["error"]
                .as_str()
                .expect("an error sentence")
                .to_string(),
        )
    }

    #[test]
    fn warehouse_errors_carry_upstream_statuses() {
        assert_eq!(
            WarehouseError::Unreachable.status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(WarehouseError::Malformed.status(), StatusCode::BAD_GATEWAY);
        // A token endpoint that does not answer is the same kind of failure as a catalog
        // that does not: 502, never 500.
        assert_eq!(
            WarehouseError::Token(crate::catalog_token::TokenError::Unreachable).status(),
            StatusCode::BAD_GATEWAY
        );
        assert_eq!(
            WarehouseError::NotFound("warehouse".into()).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn warehouse_errors_keep_their_sentences() {
        assert_eq!(
            WarehouseError::Unreachable.to_string(),
            "the catalog is not reachable"
        );
        assert_eq!(
            WarehouseError::Malformed.to_string(),
            "the catalog returned an unexpected response"
        );
        assert_eq!(
            WarehouseError::NotFound("warehouse".into()).to_string(),
            "warehouse 'warehouse' not found"
        );
        assert_eq!(
            WarehouseError::Token(crate::catalog_token::TokenError::Malformed).to_string(),
            "the catalog token endpoint answered with an unexpected body"
        );
    }

    #[test]
    fn valid_catalog_is_lower_case_letters_and_digits() {
        assert!(valid_catalog("finance"));
        assert!(valid_catalog("a"));
        assert!(valid_catalog(&"a".repeat(40)), "40 characters are allowed");
        assert!(!valid_catalog("System"), "upper case is refused");
        assert!(!valid_catalog("a-b"), "a dash is not a catalog name");
        assert!(!valid_catalog(""), "an empty name is refused");
        assert!(
            !valid_catalog(&"a".repeat(41)),
            "41 characters are too long"
        );
        assert!(
            !valid_catalog("1finance"),
            "the first character is a letter"
        );
    }

    #[tokio::test]
    async fn each_person_sees_only_their_catalogs() {
        let (trino, calls) = fake_trino(&[
            ("ada", &["warehouse", "finance", "system", "tpch"]),
            ("bob", &["warehouse", "product"]),
            ("outsider", &["warehouse"]),
        ])
        .await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let set = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<BTreeSet<_>>();

        // The finance member sees her group's catalog plus the open one; the engine's own
        // catalogs (`system`, `tpch`) are dropped even though `SHOW CATALOGS` lists them.
        let ada = person("ada");
        assert_eq!(
            allowed_catalogs(&state, Some(&ada))
                .await
                .expect("the engine answers"),
            set(&["finance", "warehouse"])
        );
        // A member of the product group sees product, not finance.
        let bob = person("bob");
        assert_eq!(
            allowed_catalogs(&state, Some(&bob))
                .await
                .expect("the engine answers"),
            set(&["product", "warehouse"])
        );
        // An outsider sees exactly what is left open to everybody.
        let outsider = person("outsider");
        assert_eq!(
            allowed_catalogs(&state, Some(&outsider))
                .await
                .expect("the engine answers"),
            set(&["warehouse"])
        );
        assert_eq!(calls.load(Ordering::SeqCst), 3, "one statement per person");

        // Within 30 s the cached answer is used: a second call asks nobody.
        assert_eq!(
            allowed_catalogs(&state, Some(&ada))
                .await
                .expect("the engine answers"),
            set(&["finance", "warehouse"])
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            3,
            "a second call within 30 s must not run SHOW CATALOGS again"
        );
    }

    #[tokio::test]
    async fn concurrent_allowed_catalogs_runs_show_catalogs_once() {
        let (trino, fake) = fake_trino_detailed(
            &[("ada", &["warehouse", "finance", "src_crm_db"])],
            Some(std::time::Duration::from_millis(50)),
        )
        .await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let ada = person("ada");

        let (a, b, c, d, e) = tokio::join!(
            allowed_catalogs(&state, Some(&ada)),
            allowed_catalogs(&state, Some(&ada)),
            allowed_catalogs(&state, Some(&ada)),
            allowed_catalogs(&state, Some(&ada)),
            allowed_catalogs(&state, Some(&ada)),
        );
        let expected = BTreeSet::from(["finance".to_string(), "warehouse".to_string()]);
        for result in [a, b, c, d, e] {
            assert_eq!(result.expect("the engine answers"), expected);
        }
        assert_eq!(
            fake.calls.load(Ordering::SeqCst),
            1,
            "five concurrent cache misses run SHOW CATALOGS once"
        );
        assert_eq!(
            *fake.sources.lock().expect("sources poisoned"),
            vec![SOURCE_CATALOG_PROBE.to_string()],
            "the probe carries the dedicated internal source"
        );
    }

    #[tokio::test]
    async fn source_catalogs_are_not_browsable() {
        let (trino, _calls) = fake_trino(&[("ada", &["warehouse", "finance", "src_crm_db"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let ada = person("ada");

        assert_eq!(
            allowed_catalogs(&state, Some(&ada))
                .await
                .expect("the engine answers"),
            BTreeSet::from(["finance".to_string(), "warehouse".to_string()])
        );
        let (name, id) = catalog_scope(&state, Some(&ada), None)
            .await
            .expect("the default catalog resolves");
        assert_eq!((name.as_str(), id.as_str()), ("warehouse", "wid-warehouse"));

        let response =
            list_catalogs(State(state.clone()), Some(axum::Extension(person("ada")))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        let names: Vec<&str> = body["catalogs"]
            .as_array()
            .expect("catalogs array")
            .iter()
            .map(|c| c["name"].as_str().expect("catalog name"))
            .collect();
        assert_eq!(names, vec!["finance", "warehouse"]);
        assert!(!names.contains(&"src_crm_db"));
    }

    #[tokio::test]
    async fn no_caller_gets_the_configured_warehouse_without_asking_the_engine() {
        let (trino, calls) = fake_trino(&[]).await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);

        assert_eq!(
            allowed_catalogs(&state, None).await.expect("one catalog"),
            BTreeSet::from(["warehouse".to_string()])
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "dev mode runs no statement"
        );

        let (name, id) = catalog_scope(&state, None, None)
            .await
            .expect("the default catalog resolves");
        assert_eq!((name.as_str(), id.as_str()), ("warehouse", "wid-warehouse"));
    }

    #[tokio::test]
    async fn catalog_scope_names_the_reason_for_a_refusal() {
        let (trino, _) = fake_trino(&[("ada", &["warehouse", "finance", "system", "tpch"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let ada = person("ada");

        let (name, id) = catalog_scope(&state, Some(&ada), Some("finance"))
            .await
            .expect("a catalog she may browse");
        assert_eq!((name.as_str(), id.as_str()), ("finance", "wid-finance"));

        // Known to the catalog, not in her list: 403 with the sentence, never proxied.
        let (status, sentence) = error_sentence(
            catalog_scope(&state, Some(&ada), Some("product"))
                .await
                .expect_err("not hers"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(sentence, "you cannot browse catalog 'product'");

        // No catalog by that name: 404.
        let (status, sentence) = error_sentence(
            catalog_scope(&state, Some(&ada), Some("nope"))
                .await
                .expect_err("unknown"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(sentence, "catalog 'nope' not found");

        // A hidden engine catalog is not offered and no warehouse carries it: 404.
        let (status, _) = error_sentence(
            catalog_scope(&state, Some(&ada), Some("system"))
                .await
                .expect_err("hidden"),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);

        let (status, sentence) = error_sentence(
            catalog_scope(&state, Some(&ada), Some("System"))
                .await
                .expect_err("invalid"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            sentence,
            "catalog name must be lower-case letters and digits"
        );
    }

    #[tokio::test]
    async fn a_person_with_no_catalog_is_told_whom_to_ask() {
        let (trino, _) = fake_trino(&[("nobody", &["system", "tpch"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);
        let nobody = person("nobody");

        let (status, sentence) = error_sentence(
            catalog_scope(&state, Some(&nobody), None)
                .await
                .expect_err("nothing to default to"),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(
            sentence,
            "no catalog is open to you yet; ask an administrator for access"
        );
    }

    #[tokio::test]
    async fn an_unreachable_engine_or_catalog_is_502() {
        let lakekeeper = fake_lakekeeper().await;
        let engine_down =
            crate::router_tests::catalog_scope_test_state("http://127.0.0.1:1", &lakekeeper);
        let ada = person("ada");
        let (status, sentence) = error_sentence(
            catalog_scope(&engine_down, Some(&ada), None)
                .await
                .expect_err("no engine"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(sentence, "the query engine is not reachable");

        let (trino, _) = fake_trino(&[("ada", &["warehouse", "finance"])]).await;
        // Nothing listens on that port: the warehouse list cannot be read.
        let catalog_down =
            crate::router_tests::catalog_scope_test_state(&trino, "http://127.0.0.1:1");
        let (status, sentence) = error_sentence(
            catalog_scope(&catalog_down, Some(&ada), Some("finance"))
                .await
                .expect_err("no catalog"),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY);
        assert_eq!(sentence, "the catalog is not reachable");
    }

    #[tokio::test]
    async fn a_lakekeeper_error_becomes_a_sentence() {
        let lakekeeper = fake_lakekeeper_namespace_error(
            StatusCode::NOT_FOUND,
            json!({"error": {"message": "Namespace does not exist", "type": "NoSuchNamespaceException", "code": 404}}),
        )
        .await;
        let state =
            crate::router_tests::catalog_scope_test_state("http://127.0.0.1:1", &lakekeeper);
        let response = proxy(&state, "/catalog/v1/wid-warehouse/namespaces".into()).await;
        let (status, sentence) = error_sentence(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(sentence, "Namespace does not exist");
    }

    #[tokio::test]
    async fn a_permission_store_outage_says_so() {
        let lakekeeper = fake_lakekeeper_namespace_error(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({"error": {"type": "AuthorizationBackendError", "code": 503, "message": "Authorization service is unavailable"}}),
        )
        .await;
        let state =
            crate::router_tests::catalog_scope_test_state("http://127.0.0.1:1", &lakekeeper);
        let response = proxy(&state, "/catalog/v1/wid-warehouse/namespaces".into()).await;
        let (status, sentence) = error_sentence(response).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            sentence,
            "the permission store is unavailable; the catalog cannot answer reads until it is back"
        );
    }

    #[tokio::test]
    async fn the_catalog_list_is_the_defaults_and_nothing_else_in_dev_mode() {
        let (trino, _) = fake_trino(&[]).await;
        let lakekeeper = fake_lakekeeper().await;
        let state = crate::router_tests::catalog_scope_test_state(&trino, &lakekeeper);

        let response = list_catalogs(State(Arc::clone(&state)), None).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(
            body,
            json!({
                "catalogs": [{
                    "name": "warehouse",
                    "id": "wid-warehouse",
                    "source": "internal",
                    "canWrite": true,
                    "managedAccess": false,
                    "canEditGrants": false,
                    "owner": null,
                    "description": null,
                    "grants": [],
                    "tags": [],
                    "supervision": "sandbox"
                }],
                "default": "warehouse",
                "layers": ["bronze", "silver", "gold"]
            })
        );
    }

    // -----------------------------------------------------------------------
    // Who owns a catalog and which groups may use it (stardelt-nova#577)
    // -----------------------------------------------------------------------

    /// A `Catalog` object carrying an owner, a description and grants, as the API
    /// server hands it over.
    fn catalog_with_access(name: &str, owner: &str, grants: &[(&str, &str)]) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": name },
            "spec": {
                "owner": owner,
                "description": "the finance lakehouse",
                "grants": grants
                    .iter()
                    .map(|(group, verb)| json!({"group": group, "verb": verb}))
                    .collect::<Vec<_>>(),
            }
        })
    }

    #[tokio::test]
    async fn catalogs_carry_owner_description_and_grants() {
        let (trino, _) = fake_trino(&[("ada", &["finance", "warehouse"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        let mut finance = catalog_with_access(
            "finance",
            "finance-team",
            &[("analysts", "select"), ("engineers", "write")],
        );
        finance["spec"]["tags"] = json!(["domain=finance"]);
        let (kube, _) = fake_catalog_api::start(vec![
            finance,
            catalog_with_access("warehouse", "platform-team", &[]),
        ])
        .await;
        let state = state_with_catalogs(&trino, &lakekeeper, kube);

        let response = list_catalogs(State(state), Some(Extension(person("ada")))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        assert_eq!(
            body["catalogs"],
            json!([{
                "name": "finance",
                "id": "wid-finance",
                "source": "internal",
                "canWrite": false,
                "managedAccess": false,
                "canEditGrants": false,
                "owner": "finance-team",
                "description": "the finance lakehouse",
                "grants": [
                    {"group": "analysts", "verb": "select"},
                    {"group": "engineers", "verb": "write"}
                ],
                "tags": ["domain=finance"],
                "supervision": "sandbox"
            }, {
                "name": "warehouse",
                "id": "wid-warehouse",
                "source": "internal",
                "canWrite": false,
                "managedAccess": false,
                "canEditGrants": false,
                "owner": "platform-team",
                "description": "the finance lakehouse",
                "grants": [],
                "tags": [],
                "supervision": "sandbox"
            }])
        );
        // A catalog whose resource carries no `status.maintenance` has no key at all.
        assert!(!body.to_string().contains("maintenance"));
    }

    /// A `Catalog` object with the resource metadata and status the owner edit dialog polls.
    fn owner_edit_catalog_object(name: &str, owner: &str) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": {
                "name": name,
                "resourceVersion": "4211",
                "generation": 8
            },
            "spec": {
                "owner": owner,
                "managedAccess": false,
                "grants": [
                    {"group": owner, "verb": "browse"},
                    {"group": "analysts", "verb": "select"}
                ]
            },
            "status": {
                "phase": "Ready",
                "observedGeneration": 7,
                "conditions": [{
                    "type": "GrantsReady",
                    "status": "True",
                    "reason": "Synced",
                    "message": "grants applied"
                }]
            }
        })
    }

    #[tokio::test]
    async fn only_the_owner_group_sees_the_edit_fields_and_their_gated_metadata() {
        let (trino, _) = fake_trino(&[
            ("ada", &["finance", "product", "sandbox", "partner"]),
            ("bob", &["finance", "product", "sandbox", "partner"]),
        ])
        .await;
        let lakekeeper = fake_lakekeeper().await;
        let mut managed = owner_edit_catalog_object("product", "finance-team");
        managed["spec"]["managedAccess"] = json!(true);
        let mut flux = owner_edit_catalog_object("sandbox", "finance-team");
        flux["metadata"]["labels"] = json!({"kustomize.toolkit.fluxcd.io/name": "platform"});
        let mut partner = external_catalog_object("partner");
        partner["spec"]["owner"] = json!("finance-team");
        let (kube, _) = fake_catalog_api::start(vec![
            owner_edit_catalog_object("finance", "finance-team"),
            managed,
            flux,
            partner,
        ])
        .await;
        let state = state_with_catalogs(&trino, &lakekeeper, kube);

        let mut owner = person("ada");
        owner.identity.groups = vec!["/org/finance-team".into()];
        let response = list_catalogs(State(Arc::clone(&state)), Some(Extension(owner))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let catalogs = body["catalogs"].as_array().expect("catalogs");
        let finance = catalogs
            .iter()
            .find(|row| row["name"] == "finance")
            .expect("finance");
        assert_eq!(
            finance,
            &json!({
                "name": "finance",
                "id": "wid-finance",
                "source": "internal",
                "canWrite": false,
                "managedAccess": false,
                "canEditGrants": true,
                "adminGroup": "stardelt-admins",
                "resourceVersion": "4211",
                "generation": 8,
                "observedGeneration": 7,
                "conditions": [{
                    "type": "GrantsReady",
                    "status": "True",
                    "reason": "Synced",
                    "message": "grants applied"
                }],
                "owner": "finance-team",
                "description": null,
                "grants": [
                    {"group": "finance-team", "verb": "browse"},
                    {"group": "analysts", "verb": "select"}
                ],
                "tags": [],
                "supervision": "sandbox"
            })
        );
        for name in ["product", "sandbox"] {
            let row = catalogs.iter().find(|row| row["name"] == name).expect(name);
            assert_eq!(row["canEditGrants"], false, "{name}: {row}");
            for key in [
                "adminGroup",
                "resourceVersion",
                "generation",
                "observedGeneration",
                "conditions",
            ] {
                assert!(row.get(key).is_none(), "{name} carries {key}: {row}");
            }
        }
        let partner = catalogs
            .iter()
            .find(|row| row["name"] == "partner")
            .expect("partner");
        assert_eq!(partner["source"], "external");
        assert!(partner.get("managedBy").is_none(), "partner: {partner}");
        let flux = catalogs
            .iter()
            .find(|row| row["name"] == "sandbox")
            .unwrap();
        assert_eq!(flux["managedBy"], "Flux");
        for key in [
            "adminGroup",
            "resourceVersion",
            "generation",
            "observedGeneration",
            "conditions",
        ] {
            assert!(
                partner.get(key).is_none(),
                "partner carries {key}: {partner}"
            );
        }

        let bob = person("bob");
        let response = list_catalogs(State(state), Some(Extension(bob))).await;
        let body = json_body(response).await;
        for row in body["catalogs"].as_array().expect("catalogs") {
            assert_eq!(row["canEditGrants"], false, "{row}");
            for key in [
                "adminGroup",
                "resourceVersion",
                "generation",
                "observedGeneration",
                "conditions",
            ] {
                assert!(row.get(key).is_none(), "{row} carries {key}");
            }
        }
    }

    #[tokio::test]
    async fn an_overage_token_is_not_offered_the_owner_edit() {
        let (trino, _) = fake_trino(&[("ada", &["finance"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        let (kube, _) =
            fake_catalog_api::start(vec![owner_edit_catalog_object("finance", "finance-team")])
                .await;
        let state = state_with_catalogs(&trino, &lakekeeper, kube);
        let mut overage = person("ada");
        overage.identity.groups = vec!["/org/finance-team".into()];
        overage.identity.groups_overage = true;

        let response = list_catalogs(State(state), Some(Extension(overage))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let finance = &body["catalogs"][0];
        assert_eq!(finance["canEditGrants"], false, "{finance}");
        for key in [
            "adminGroup",
            "resourceVersion",
            "generation",
            "observedGeneration",
            "conditions",
        ] {
            assert!(finance.get(key).is_none(), "{finance} carries {key}");
        }
    }

    /// An external `Catalog` object (#71) carrying fields Nova must never expose (a URI and a
    /// credential reference).
    fn external_catalog_object(name: &str) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": name },
            "spec": {
                "source": "external",
                "owner": "finops",
                "external": {
                    "connectionRef": "partner-iceberg",
                    "readOnly": true,
                    "environment": "production",
                    "uri": "https://partner.example.com/iceberg",
                    "credentialSecretRef": { "name": "partner-creds" }
                },
                "grants": [{ "group": "analysts", "verb": "browse" }]
            }
        })
    }

    #[tokio::test]
    async fn an_external_catalog_lists_without_a_lakekeeper_warehouse_and_refuses_writes() {
        let (trino, _) = fake_trino(&[
            ("ada", &["partner", "finance"]),
            ("root", &["partner", "finance"]),
        ])
        .await;
        // `partner` is external and has no local Lakekeeper warehouse.
        let lakekeeper = fake_lakekeeper_names(&["finance"]).await;
        let (kube, _) = fake_catalog_api::start(vec![
            external_catalog_object("partner"),
            catalog_with_access("finance", "finance-team", &[("analysts", "select")]),
        ])
        .await;
        let state = state_with_catalogs(&trino, &lakekeeper, kube);
        let ada = person("ada");

        let response = list_catalogs(State(Arc::clone(&state)), Some(Extension(ada.clone()))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let catalogs = body["catalogs"].as_array().expect("catalogs");
        let partner = catalogs
            .iter()
            .find(|catalog| catalog["name"] == "partner")
            .expect("partner is listed");
        assert_eq!(partner["id"], "", "external catalogs have no warehouse id");
        assert_eq!(partner["source"], "external");
        assert_eq!(
            partner["external"],
            json!({"readOnly": true, "environment": "production"})
        );
        assert_eq!(partner["canWrite"], false);
        let text = body.to_string();
        assert!(!text.contains("partner.example.com"), "{text}");
        assert!(!text.contains("partner-creds"), "{text}");
        assert!(!text.contains("partner-iceberg"), "{text}");
        let finance = catalogs
            .iter()
            .find(|catalog| catalog["name"] == "finance")
            .expect("finance is listed");
        assert_eq!(finance["id"], "wid-finance");

        // The catalog scope resolves an external catalog with an empty warehouse id.
        assert_eq!(
            catalog_scope(&state, Some(&ada), Some("partner"))
                .await
                .expect("an external catalog is browsable"),
            ("partner".to_string(), String::new())
        );

        // Administrators do not bypass read-only: no write, no schema, no rollback.
        let mut admin = person("root");
        admin.identity.is_admin = true;
        assert!(
            !catalog_can_write(&state, Some(&admin), "partner").await,
            "an administrator cannot write an external catalog"
        );
        assert!(
            catalog_can_write(&state, Some(&admin), "finance").await,
            "an internal catalog keeps the administrator rule"
        );
        assert!(
            !identity_can_write_catalog(&state, &admin.identity, "partner").await,
            "the identity helper refuses external catalogs too"
        );

        let response = create_namespace(
            State(Arc::clone(&state)),
            Query(CatalogParam {
                catalog: Some("partner".into()),
            }),
            Some(Extension(admin.clone())),
            ApiJson(CreateNamespaceRequest {
                namespace: "shop".into(),
            }),
        )
        .await;
        let (status, sentence) = error_sentence(response).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(sentence.contains("external and read-only"), "{sentence}");

        let response = table_rollback(
            State(state),
            Path(("shop".into(), "orders".into())),
            Query(CatalogParam {
                catalog: Some("partner".into()),
            }),
            Some(Extension(admin)),
            ApiJson(RollbackRequest { snapshot_id: 1 }),
        )
        .await;
        let (status, sentence) = error_sentence(response).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(sentence.contains("external and read-only"), "{sentence}");
    }

    #[tokio::test]
    async fn a_failed_access_list_still_lists_catalogs() {
        let (trino, _) = fake_trino(&[("ada", &["finance"])]).await;
        let lakekeeper = fake_lakekeeper().await;
        // A cluster client whose API server does not answer: the list fails.
        let client =
            kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
                .expect("a client for an unreachable API server");
        let state = state_with_catalogs(&trino, &lakekeeper, client);

        let response = list_catalogs(State(state), Some(Extension(person("ada")))).await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "a failed access list must not fail the catalog list"
        );
        let body = json_body(response).await;
        assert_eq!(body["catalogs"][0]["name"], "finance");
        assert_eq!(body["catalogs"][0]["owner"], Value::Null);
        assert_eq!(body["catalogs"][0]["grants"], json!([]));
    }

    // -----------------------------------------------------------------------
    // Medallion layers (stardelt-nova#109): label first, name second, layers first
    // -----------------------------------------------------------------------

    #[test]
    fn layer_from_label() {
        assert_eq!(LAYER_LABEL, "stardelt.io/layer");
        assert_eq!(
            layer_of_object(&catalog_object("shared", Some("gold"))).as_deref(),
            Some("gold")
        );
        // The label counts on any catalog, and it wins over the name.
        assert_eq!(
            layer_of_object(&catalog_object("bronze", Some("silver"))).as_deref(),
            Some("silver")
        );
        assert_eq!(
            layer_of_object(&catalog_object("finance", Some("bronze"))).as_deref(),
            Some("bronze")
        );
        // A hand-written `Gold` is gold; the API answers the lower-case spelling.
        assert_eq!(
            layer_of_object(&catalog_object("shared", Some(" Gold "))).as_deref(),
            Some("gold")
        );
    }

    #[test]
    fn layer_from_name_when_no_label() {
        for layer in DEFAULT_LAYERS {
            assert_eq!(
                layer_of_object(&catalog_object(layer, None)).as_deref(),
                Some(layer)
            );
        }
        assert_eq!(layer_of_object(&catalog_object("warehouse", None)), None);
        assert_eq!(layer_of_object(&catalog_object("shared", None)), None);
    }

    #[test]
    fn parse_layers_default_when_unset() {
        assert_eq!(
            parse_layers(None),
            vec![
                "bronze".to_string(),
                "silver".to_string(),
                "gold".to_string()
            ]
        );
    }

    #[test]
    fn parse_layers_empty_turns_layers_off() {
        assert!(parse_layers(Some("")).is_empty());
    }

    #[test]
    fn parse_layers_trims_dedupes_and_drops_invalid() {
        assert_eq!(
            parse_layers(Some(" 10_raw, 20_clean,,10_raw, bad value!,30_serve ")),
            vec![
                "10_raw".to_string(),
                "20_clean".to_string(),
                "30_serve".to_string()
            ]
        );
    }

    #[test]
    fn layer_value_in_custom_list() {
        let layers: Vec<String> = ["10_raw", "20_clean", "30_serve"]
            .iter()
            .map(|layer| (*layer).to_string())
            .collect();
        assert_eq!(
            layer_value_in(&layers, "20_CLEAN"),
            Some("20_clean".to_string())
        );
        assert_eq!(layer_value_in(&layers, "gold"), None);
    }

    #[test]
    fn layer_rank_in_custom_order() {
        let layers: Vec<String> = ["10_raw", "20_clean", "30_serve"]
            .iter()
            .map(|layer| (*layer).to_string())
            .collect();
        assert_eq!(layer_rank_in(&layers, Some("10_raw")), 0);
        assert_eq!(layer_rank_in(&layers, Some("20_clean")), 1);
        assert_eq!(layer_rank_in(&layers, Some("30_serve")), 2);
        assert_eq!(layer_rank_in(&layers, Some("bronze")), 3);
        assert_eq!(layer_rank_in(&layers, None), 3);
    }

    #[test]
    fn sort_by_layer_in_custom_order() {
        let layers: Vec<String> = ["10_raw", "20_clean", "30_serve"]
            .into_iter()
            .map(String::from)
            .collect();
        let mut rows = vec![
            ("zeta", None),
            ("gold", Some("gold")),
            ("serve", Some("30_serve")),
            ("raw", Some("10_raw")),
            ("clean", Some("20_clean")),
            ("alpha", None),
        ];
        sort_by_layer_in(&layers, &mut rows, |row| row.1, |row| row.0);
        let names: Vec<&str> = rows.iter().map(|row| row.0).collect();
        assert_eq!(names, ["raw", "clean", "serve", "alpha", "gold", "zeta"]);
    }

    #[test]
    fn layers_off_rank_everything_equal() {
        let layers: Vec<String> = Vec::new();
        assert_eq!(layer_rank_in(&layers, Some("bronze")), 0);
        assert_eq!(layer_rank_in(&layers, None), 0);
    }

    #[test]
    fn invalid_label_ignored() {
        assert_eq!(
            layer_of_object(&catalog_object("shared", Some("platinum"))),
            None
        );
        assert_eq!(layer_of_object(&catalog_object("shared", Some(""))), None);
        assert_eq!(
            layer_of_object(&catalog_object("shared", Some("gold, silver"))),
            None
        );
        // The name convention is the second rule, not a fallback value of the label.
        assert_eq!(
            layer_of_object(&catalog_object("silver", Some("platinum"))).as_deref(),
            Some("silver")
        );
    }

    #[test]
    fn environment_of_object_accepts_only_production() {
        assert_eq!(ENVIRONMENT_LABEL, "stardelt.io/environment");
        let with = |value: Option<&str>| {
            let mut object = catalog_object("finance", None);
            if let Some(value) = value {
                object["metadata"]["labels"] = json!({ ENVIRONMENT_LABEL: value });
            }
            environment_of_object(&object)
        };
        assert_eq!(with(Some("production")), Some("production".to_string()));
        assert_eq!(with(Some("Production")), None);
        assert_eq!(with(Some("prod")), None);
        assert_eq!(with(None), None);
    }

    #[tokio::test]
    async fn sorted_bronze_silver_gold_then_alphabetical() {
        let names = ["warehouse", "shared", "gold", "alpha", "bronze", "silver"];
        let (trino, _) = fake_trino(&[("ada", &names)]).await;
        let lakekeeper = fake_lakekeeper_names(&names).await;
        // `shared` is labelled gold; `warehouse` carries no layer; the rest follow the name.
        let (kube, _) = fake_catalog_api::start(vec![
            catalog_object("shared", Some("gold")),
            catalog_object("warehouse", None),
        ])
        .await;
        let state = state_with_catalogs(&trino, &lakekeeper, kube);

        let response = list_catalogs(State(state), Some(Extension(person("ada")))).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = json_body(response).await;
        let listed: Vec<(&str, Option<&str>)> = body["catalogs"]
            .as_array()
            .expect("a list")
            .iter()
            .map(|catalog| {
                (
                    catalog["name"].as_str().expect("a name"),
                    catalog["layer"].as_str(),
                )
            })
            .collect();
        assert_eq!(
            listed,
            [
                ("bronze", Some("bronze")),
                ("silver", Some("silver")),
                ("gold", Some("gold")),
                ("shared", Some("gold")),
                ("alpha", None),
                ("warehouse", None),
            ]
        );
        assert_eq!(body["default"], "warehouse");
    }

    #[tokio::test]
    async fn cache_ttl() {
        let (kube, fake) = fake_catalog_api::start(vec![
            catalog_object("bronze", None),
            catalog_object("shared", Some("gold")),
            catalog_object("finance", Some("platinum")),
        ])
        .await;
        let state = crate::router_tests::test_state_with_kube(kube);

        let first = catalog_layers_within(&state, LAYERS_TTL).await;
        assert_eq!(
            first,
            HashMap::from([
                ("bronze".to_string(), "bronze".to_string()),
                ("shared".to_string(), "gold".to_string()),
            ]),
            "the label first, the name convention second, an invalid label never"
        );
        assert_eq!(fake.lists.load(Ordering::SeqCst), 1);
        // Inside the TTL the map answers and the API server is not asked again.
        assert_eq!(catalog_layers_within(&state, LAYERS_TTL).await, first);
        assert_eq!(fake.lists.load(Ordering::SeqCst), 1);
        // Expired (an explicit zero TTL, rather than a minute's wait): one list again.
        assert_eq!(catalog_layers_within(&state, Duration::ZERO).await, first);
        assert_eq!(fake.lists.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn plain_names_pass_through() {
        assert_eq!(
            path_segment("nyc_taxi-2024").as_deref(),
            Some("nyc_taxi-2024")
        );
    }

    #[test]
    fn separators_and_specials_are_encoded() {
        assert_eq!(path_segment("a/../b").as_deref(), Some("a%2F..%2Fb"));
        assert_eq!(path_segment("x?y#z").as_deref(), Some("x%3Fy%23z"));
        // Iceberg REST joins nested namespace levels with the unit separator.
        assert_eq!(path_segment("a\u{1f}b").as_deref(), Some("a%1Fb"));
        assert_eq!(path_segment("ä").as_deref(), Some("%C3%A4"));
    }

    #[test]
    fn dot_segments_and_empty_are_refused() {
        assert_eq!(path_segment(""), None);
        assert_eq!(path_segment("."), None);
        assert_eq!(path_segment(".."), None);
    }

    #[test]
    fn history_sql_quotes_the_metadata_table() {
        let sql = history_sql("warehouse", "demo", "t");
        assert!(
            sql.contains("\"t$snapshots\""),
            "metadata table must stay quoted: {sql}"
        );
        assert!(sql.contains("LIMIT 100"), "history is bounded: {sql}");
        assert!(sql.contains("\"demo\""), "namespace must be quoted: {sql}");
        assert!(
            sql.contains("\"warehouse\""),
            "catalog must be quoted: {sql}"
        );
    }

    #[test]
    fn rollback_sql_embeds_only_an_integer() {
        assert_eq!(
            rollback_sql("finance", "a", "t", 42),
            "ALTER TABLE \"finance\".\"a\".\"t\" EXECUTE rollback_to_snapshot(42)"
        );
    }

    #[test]
    fn sql_builders_escape_double_quotes() {
        let sql = history_sql("warehouse", "a\"b", "t");
        assert!(sql.contains("\"a\"\"b\""), "quote must be doubled: {sql}");
        let sql = rollback_sql("fin\"ance", "a", "x\"y", 7);
        assert!(sql.contains("\"x\"\"y\""), "quote must be doubled: {sql}");
        assert!(
            sql.contains("\"fin\"\"ance\""),
            "the catalog is an identifier too: {sql}"
        );
        // No raw interpolation: the doubled quote is the only quoting present.
        assert!(!sql.contains("\"y\"\""), "unexpected quoting: {sql}");
    }

    #[test]
    fn rollback_accepts_a_string_snapshot_id() {
        // The UI keeps 64-bit ids as strings (past JS safe-integer range).
        let req: super::RollbackRequest =
            serde_json::from_value(serde_json::json!({"snapshot_id": "5972469351597084165"}))
                .expect("string id");
        assert_eq!(req.snapshot_id, 5_972_469_351_597_084_165);
        let req: super::RollbackRequest =
            serde_json::from_value(serde_json::json!({"snapshot_id": 42})).expect("number id");
        assert_eq!(req.snapshot_id, 42);
        assert!(
            serde_json::from_value::<super::RollbackRequest>(
                serde_json::json!({"snapshot_id": "not-an-id"})
            )
            .is_err(),
            "a non-numeric string must not become SQL"
        );
    }

    #[test]
    fn access_of_applies_the_implications() {
        let grants = vec![
            json!({ "group": "demo", "verb": "browse" }),
            json!({ "group": "demo", "verb": "select" }),
            json!({ "group": "demo", "verb": "write" }),
            json!({ "group": "demo", "verb": "create" }),
            json!({ "group": "visitors", "verb": "browse" }),
            json!({ "group": "visitors", "verb": "select" }),
        ];
        let groups = vec!["visitors".to_string()];
        let (may, via, write_granted_to) = access_of(&groups, &grants);
        assert_eq!(may, vec!["browse", "select"]);
        assert_eq!(via["select"], json!(["visitors"]));
        assert_eq!(write_granted_to, vec!["demo"]);
    }

    #[test]
    fn access_of_matches_a_group_path() {
        let grants = vec![json!({ "group": "demo", "verb": "write" })];
        let groups = vec!["/org/demo".to_string()];
        let (may, _, _) = access_of(&groups, &grants);
        assert_eq!(may, vec!["browse", "select", "write"]);
    }

    #[test]
    fn history_stringifies_snapshot_ids_without_losing_bits() {
        use serde_json::json;
        let r = crate::trino::QueryResult {
            columns: vec![
                crate::trino::Column {
                    name: "committed_at".into(),
                    r#type: "timestamp".into(),
                },
                crate::trino::Column {
                    name: "snapshot_id".into(),
                    r#type: "bigint".into(),
                },
                crate::trino::Column {
                    name: "parent_id".into(),
                    r#type: "bigint".into(),
                },
            ],
            rows: vec![vec![
                json!("2026-10-17 19:58:01.577 UTC"),
                json!(5_972_469_351_597_084_165_i64),
                json!(null),
            ]],
            row_count: 1,
            query_id: None,
            stats: None,
            truncated: false,
        };
        let out = super::stringify_snapshot_ids(r);
        assert_eq!(
            out.rows[0][1],
            json!("5972469351597084165"),
            "the id must survive JSON.parse in the browser"
        );
    }

    #[test]
    fn effective_supervision_prefers_spec_then_legacy_label_then_sandbox() {
        assert_eq!(
            effective_supervision(&json!({})),
            CatalogSupervision::Sandbox
        );
        assert_eq!(
            effective_supervision(&json!({
                "metadata": { "labels": { ENVIRONMENT_LABEL: "production" } }
            })),
            CatalogSupervision::Production
        );
        assert_eq!(
            effective_supervision(&json!({
                "metadata": { "labels": { ENVIRONMENT_LABEL: "production" } },
                "spec": { "supervision": "curated" }
            })),
            CatalogSupervision::Curated
        );
        assert_eq!(
            effective_supervision(&json!({
                "metadata": { "labels": { ENVIRONMENT_LABEL: "production" } },
                "spec": { "supervision": "sandbox" }
            })),
            CatalogSupervision::Sandbox
        );
        assert_eq!(
            effective_supervision(&json!({ "spec": { "supervision": "production" } })),
            CatalogSupervision::Production
        );
        assert_eq!(
            effective_supervision(&json!({ "spec": { "supervision": "unknown" } })),
            CatalogSupervision::Sandbox
        );
    }

    #[test]
    fn caller_is_owner_checks_membership_and_overage() {
        let mut who = crate::auth::Identity {
            sub: "s".into(),
            display_name: "ada".into(),
            email: None,
            name: None,
            groups: vec!["stardelt-finops".into()],
            roles: vec![],
            groups_overage: false,
            is_admin: false,
        };
        assert!(caller_is_owner(&who, Some("stardelt-finops")));
        assert!(!caller_is_owner(&who, Some("finops")));
        assert!(!caller_is_owner(&who, Some("stardelt-analytics")));
        who.groups = vec!["org/finops".into()];
        assert!(caller_is_owner(&who, Some("finops")));
        who.groups = vec!["stardelt-finops".into()];
        assert!(!caller_is_owner(&who, None));
        who.groups_overage = true;
        assert!(!caller_is_owner(&who, Some("stardelt-finops")));
    }

    #[tokio::test]
    async fn catalog_supervision_and_owner_without_a_cluster_is_sandbox() {
        let state = crate::router_tests::test_state();
        assert_eq!(
            catalog_supervision_and_owner(&state, "gold").await,
            (CatalogSupervision::Sandbox, None)
        );
    }
}
