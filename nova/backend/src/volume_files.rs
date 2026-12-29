//! Volume file gateway (stardelt/stardelt#92, slice a): list, with path hygiene,
//! grants and audit. Design note `design/volumes.md` §5.
//!
//! Rules this module fixes for every slice:
//! - the client never sends the volume prefix, the bucket or a raw key;
//! - every key is `<catalog>/<name>/` plus a cleaned relative path;
//! - an answer never carries the bucket, the prefix, a signed URL or an S3 body.

use std::sync::Arc;

use axum::{
    Extension, Json, Router,
    extract::{Path, Query, Request, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hmac::{Hmac, KeyInit as _, Mac as _};
use kube::api::{Api, ApiResource, DynamicObject};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::Sha256;
use stardelt_crds::connection::{Connection, ConnectionType, join_s3_prefix, s3_settings_ok};
use stardelt_crds::volume::Volume as VolumeKind;
use url::Url;
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::{Identity, Principal};
use crate::notebooks::NotebookConfig;
use crate::volumes::caller_verbs;
use rusty_s3::{S3Action, UrlStyle};

const S3_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(20);
pub(crate) const PRESIGN_TTL: std::time::Duration = std::time::Duration::from_secs(300);
const S3_REGION: &str = "us-east-1";
/// Where the operator projects external volume connection credentials:
/// `<mount>/<connection>/{accessKeyId,secretAccessKey}`.
const VOLUME_KEYS_PATH: &str = "/var/run/stardelt/volume-keys";
pub(crate) const MAX_UPLOAD_BYTES: usize = 25 * 1024 * 1024;

/// Seconds since the Unix epoch from the standard library's clock: the workspace
/// builds `chrono` without its `clock` feature, so `Utc::now()` does not exist.
fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[derive(Debug)]
#[allow(dead_code)]
pub enum VolumeStoreError {
    Unreachable,
    Refused(u16),
    Malformed,
}

pub struct VolumeStore {
    http: reqwest::Client,
    bucket: rusty_s3::Bucket,
    credentials: rusty_s3::Credentials,
}

/// A fresh per-process HMAC key for volume presigned links.
pub(crate) fn new_link_key() -> Result<[u8; 32], String> {
    let mut link_key = [0u8; 32];
    getrandom::fill(&mut link_key).map_err(|_| "no randomness for the link key".to_string())?;
    Ok(link_key)
}

impl VolumeStore {
    pub fn new(http: reqwest::Client, config: NotebookConfig) -> Result<Self, String> {
        let bucket = rusty_s3::Bucket::new(
            config.endpoint,
            rusty_s3::UrlStyle::Path,
            config.bucket,
            S3_REGION,
        )
        .map_err(|e| format!("the S3 endpoint or bucket is not usable: {e}"))?;
        Ok(Self {
            http,
            bucket,
            credentials: rusty_s3::Credentials::new(config.access_key, config.secret_key.expose()),
        })
    }

    pub fn from_env(http: reqwest::Client) -> Result<Option<Self>, String> {
        match NotebookConfig::from_env()? {
            None => Ok(None),
            Some(cfg) => {
                let volume_bucket = std::env::var("NOVA_S3_VOLUME_BUCKET")
                    .ok()
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
                    .unwrap_or_else(|| "volumes".to_string());
                let cfg = NotebookConfig {
                    endpoint: cfg.endpoint,
                    access_key: cfg.access_key,
                    secret_key: cfg.secret_key,
                    bucket: volume_bucket,
                };
                Ok(Some(Self::new(http, cfg)?))
            }
        }
    }
}

pub(crate) async fn send_s3(
    request: reqwest::RequestBuilder,
) -> Result<reqwest::Response, VolumeStoreError> {
    let response = request.timeout(S3_TIMEOUT).send().await.map_err(|e| {
        tracing::warn!(error = %e, "volume store request failed");
        VolumeStoreError::Unreachable
    })?;
    if !response.status().is_success() {
        let status = response.status().as_u16();
        tracing::warn!(status, "volume store refused a request");
        return Err(VolumeStoreError::Refused(status));
    }
    Ok(response)
}

/// Where the projected external-volume credentials live; `NOVA_VOLUME_KEYS_DIR` is the
/// test seam, matching the operator's `/var/run/stardelt/volume-keys` mount.
pub(crate) fn volume_keys_dir() -> std::path::PathBuf {
    match std::env::var("NOVA_VOLUME_KEYS_DIR") {
        Ok(dir) if !dir.trim().is_empty() => std::path::PathBuf::from(dir),
        _ => std::path::PathBuf::from(VOLUME_KEYS_PATH),
    }
}

/// The S3 key pair projected for `connection`, or `None` when the mount does not hold both
/// fields yet. The names can only be a resource name; a path separator is refused.
pub(crate) fn read_connection_s3_creds(connection: &str) -> Option<rusty_s3::Credentials> {
    if connection.is_empty()
        || connection.len() > 40
        || connection.contains('/')
        || connection.contains('\\')
        || connection.contains("..")
    {
        return None;
    }
    let base = volume_keys_dir().join(connection);
    let key = std::fs::read_to_string(base.join("accessKeyId")).ok()?;
    let secret = std::fs::read_to_string(base.join("secretAccessKey")).ok()?;
    let key = key.trim();
    let secret = secret.trim();
    if key.is_empty() || secret.is_empty() {
        return None;
    }
    Some(rusty_s3::Credentials::new(
        key.to_string(),
        secret.to_string(),
    ))
}

/// A Kubernetes object name (DNS-1123 label): the only shape a volume `{name}` may take.
pub(crate) fn valid_volume_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 63 {
        return false;
    }
    let is_alnum = |c: u8| c.is_ascii_lowercase() || c.is_ascii_digit();
    if !is_alnum(bytes[0]) || !is_alnum(*bytes.last().unwrap()) {
        return false;
    }
    bytes.iter().all(|&c| is_alnum(c) || c == b'-')
}

pub(crate) fn clean_path(raw: &str, folder: bool) -> Result<String, &'static str> {
    if raw.chars().any(char::is_control) || raw.contains('\\') {
        return Err("the path contains a control character or a backslash");
    }
    if raw.len() > 900 {
        return Err("the path is longer than 900 bytes");
    }
    if raw.starts_with('/') {
        return Err("the path must not start with a slash");
    }
    if folder {
        if raw.is_empty() {
            return Ok(raw.to_string());
        }
        if !raw.ends_with('/') {
            return Err("a folder path must end with a slash");
        }
    } else {
        if raw.is_empty() {
            return Err("the path must not be empty");
        }
        if raw.ends_with('/') {
            return Err("a file path must not end with a slash");
        }
    }
    // Validate segments. A single trailing slash (the folder marker) is allowed for
    // folders; every other empty segment is refused.
    let stripped = if folder && raw.ends_with('/') {
        &raw[..raw.len() - 1]
    } else {
        raw
    };
    for segment in stripped.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err("the path has an empty, '.' or '..' segment");
        }
    }
    Ok(raw.to_string())
}

pub(crate) fn served_type(path: &str) -> (&'static str, bool) {
    let ext = path.rsplit('.').next().unwrap_or("");
    let has_dot = path.contains('.');
    let ext = if has_dot { ext } else { "" };
    let ext = ext.to_ascii_lowercase();
    match ext.as_str() {
        "txt" | "log" | "md" => ("text/plain; charset=utf-8", true),
        "csv" => ("text/csv; charset=utf-8", true),
        "json" => ("application/json", true),
        "png" => ("image/png", true),
        "jpg" | "jpeg" => ("image/jpeg", true),
        "gif" => ("image/gif", true),
        "webp" => ("image/webp", true),
        _ => ("application/octet-stream", false),
    }
}

pub(crate) fn disposition(path: &str, inline: bool) -> String {
    let file_name = path.rsplit('/').next().unwrap_or(path);
    let mode = if inline { "inline" } else { "attachment" };
    let encoded =
        percent_encoding::utf8_percent_encode(file_name, percent_encoding::NON_ALPHANUMERIC);
    format!("{mode}; filename*=UTF-8''{encoded}")
}

pub(crate) fn refuse(
    status: StatusCode,
    code: &'static str,
    sentence: impl Into<String>,
) -> Response {
    (
        status,
        Json(json!({ "error": sentence.into(), "code": code })),
    )
        .into_response()
}

/// Where the target's bytes live: the platform volume store, or the external connection's
/// bucket and projected key pair.
#[allow(clippy::large_enum_variant)]
pub(crate) enum TargetBackend {
    Managed,
    External {
        bucket: rusty_s3::Bucket,
        credentials: rusty_s3::Credentials,
    },
}

pub(crate) struct Target {
    pub name: String,
    pub prefix: String,
    pub backend: TargetBackend,
}

fn external_connection_unavailable(name: &str) -> Response {
    refuse(
        StatusCode::CONFLICT,
        "external_connection_unavailable",
        format!("volume {name} has no usable external storage connection"),
    )
}

fn valid_connection_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 40
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && bytes.last().is_some_and(|&b| b != b'-')
}

/// Resolve the `s3` connection behind an external volume, re-verifying everything the
/// operator checked: type, usability by the catalog owner, settings and readiness. Every
/// refusal is the same volume-only sentence, so no connection, bucket, endpoint or prefix
/// leaks. Missing projected credentials are a separate 503.
#[allow(clippy::result_large_err)]
async fn external_backend(
    client: kube::Client,
    name: &str,
    catalog: &str,
    external: &serde_json::Map<String, Value>,
) -> Result<(String, TargetBackend), Response> {
    let connection_name = external
        .get("connection")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if !valid_connection_name(connection_name) {
        return Err(external_connection_unavailable(name));
    }
    let catalog_api = crate::admin_catalogs::catalogs_api(client.clone());
    let owner = match catalog_api.get_opt(catalog).await {
        Ok(Some(obj)) => serde_json::to_value(&obj).ok().and_then(|v| {
            v.get("spec")
                .and_then(|s| s.get("owner"))
                .and_then(Value::as_str)
                .map(str::to_string)
        }),
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(error = %e, "catalog lookup for external volume failed");
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "cluster_unavailable",
                "the cluster did not answer",
            ));
        }
    };
    let Some(owner) = owner.filter(|owner| !owner.is_empty()) else {
        return Err(external_connection_unavailable(name));
    };
    let conn_api: Api<Connection> = Api::namespaced(client, &crate::cluster::namespace());
    let connection = match conn_api.get_opt(connection_name).await {
        Ok(Some(connection)) => connection,
        Ok(None) => return Err(external_connection_unavailable(name)),
        Err(e) => {
            tracing::warn!(error = %e, "connection lookup for external volume failed");
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "cluster_unavailable",
                "the cluster did not answer",
            ));
        }
    };
    if connection.spec.type_ != ConnectionType::S3
        || !connection.spec.usable_by_group(&owner)
        || s3_settings_ok(&connection.spec.config).is_err()
        || !connection
            .status
            .as_ref()
            .is_some_and(|status| status.ready)
    {
        return Err(external_connection_unavailable(name));
    }
    let Some(credentials) = read_connection_s3_creds(connection_name) else {
        return Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "credentials_unavailable",
            format!("the credentials for volume {name}'s external storage are not available yet"),
        ));
    };
    let config = &connection.spec.config;
    let bucket_name = config.get("bucket").cloned().unwrap_or_default();
    let region = config
        .get("region")
        .cloned()
        .unwrap_or_else(|| S3_REGION.to_string());
    let custom_endpoint = config.get("endpoint").cloned();
    let endpoint_url = match &custom_endpoint {
        Some(endpoint) => endpoint.clone(),
        None => format!("https://s3.{region}.amazonaws.com"),
    };
    let endpoint = Url::parse(&endpoint_url).map_err(|_| external_connection_unavailable(name))?;
    let style = match config.get("pathStyle").map(String::as_str) {
        Some("true") => UrlStyle::Path,
        Some("false") => UrlStyle::VirtualHost,
        _ if custom_endpoint.is_some() => UrlStyle::Path,
        _ => UrlStyle::VirtualHost,
    };
    let bucket = rusty_s3::Bucket::new(endpoint, style, bucket_name, region)
        .map_err(|_| external_connection_unavailable(name))?;
    let ext_prefix = external.get("prefix").and_then(Value::as_str);
    let joined = join_s3_prefix(config.get("prefix").map(String::as_str), ext_prefix);
    let prefix = if joined.is_empty() {
        String::new()
    } else {
        format!("{joined}/")
    };
    Ok((
        prefix,
        TargetBackend::External {
            bucket,
            credentials,
        },
    ))
}

/// The volume half of [`authorize`]: the Volume and catalog reads with their
/// 404/409/502/503 answers, without any grant check. A presigned link runs
/// this at use time, never the grant check again.
#[allow(clippy::result_large_err)]
pub(crate) async fn lookup(state: &AppState, name: &str) -> Result<Target, Response> {
    if !valid_volume_name(name) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "volume_not_found",
            format!("no volume {name}"),
        ));
    }
    let Some(client) = state.kube.clone() else {
        return Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster_unavailable",
            "Nova has no cluster connection",
        ));
    };
    let volume_api: Api<DynamicObject> = Api::namespaced_with(
        client.clone(),
        &crate::cluster::namespace(),
        &ApiResource::erase::<VolumeKind>(&()),
    );
    let volume = match volume_api.get_opt(name).await {
        Ok(Some(obj)) => obj,
        Ok(None) => {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                "volume_not_found",
                format!("no volume {name}"),
            ));
        }
        Err(e) => {
            tracing::warn!(error = %e, "volume lookup failed");
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "cluster_unavailable",
                "the cluster did not answer",
            ));
        }
    };
    let volume_value = serde_json::to_value(&volume).unwrap_or(Value::Null);
    let volume_name = volume_value
        .get("metadata")
        .and_then(|m| m.get("name"))
        .and_then(Value::as_str)
        .unwrap_or(name)
        .to_string();
    let spec = volume_value.get("spec").cloned().unwrap_or(Value::Null);
    let catalog = spec
        .get("catalog")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if catalog.is_empty() {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "volume_not_found",
            format!("no volume {name}"),
        ));
    }
    let (prefix, backend) = match spec
        .get("storage")
        .and_then(|s| s.get("external"))
        .and_then(Value::as_object)
    {
        Some(external) => external_backend(client.clone(), name, &catalog, external).await?,
        None => {
            let catalog_api = crate::admin_catalogs::catalogs_api(client);
            if let Err(e) = catalog_api.get_opt(&catalog).await {
                tracing::warn!(error = %e, "catalog lookup for volume owner failed");
                return Err(refuse(
                    StatusCode::BAD_GATEWAY,
                    "cluster_unavailable",
                    "the cluster did not answer",
                ));
            }
            (format!("{catalog}/{volume_name}/"), TargetBackend::Managed)
        }
    };
    Ok(Target {
        name: volume_name.clone(),
        prefix,
        backend,
    })
}

/// The client, bucket and key pair to reach `target`. A managed target needs the platform
/// store; an external target carries its own bucket and projected credentials.
#[allow(clippy::result_large_err)]
pub(crate) fn resolve_s3<'a>(
    state: &'a AppState,
    target: &'a Target,
) -> Result<
    (
        &'a reqwest::Client,
        &'a rusty_s3::Bucket,
        &'a rusty_s3::Credentials,
    ),
    Response,
> {
    match &target.backend {
        TargetBackend::Managed => {
            let Some(store) = state.volume_store.as_ref() else {
                return Err(refuse(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "store_not_configured",
                    "volume storage is not configured",
                ));
            };
            Ok((&store.http, &store.bucket, &store.credentials))
        }
        TargetBackend::External {
            bucket,
            credentials,
        } => Ok((&state.http, bucket, credentials)),
    }
}

#[allow(clippy::result_large_err)]
pub(crate) async fn authorize(
    state: &AppState,
    identity: &Identity,
    name: &str,
    verb: &str,
) -> Result<Target, Response> {
    if !valid_volume_name(name) {
        return Err(refuse(
            StatusCode::NOT_FOUND,
            "volume_not_found",
            format!("no volume {name}"),
        ));
    }
    if identity.groups_overage && !identity.is_admin {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "groups_unknown",
            "your sign-in does not carry your groups, so Nova cannot tell what you may do in this volume",
        ));
    }
    let target = lookup(state, name).await?;
    let Some(client) = state.kube.clone() else {
        return Err(refuse(
            StatusCode::SERVICE_UNAVAILABLE,
            "cluster_unavailable",
            "Nova has no cluster connection",
        ));
    };
    let volume_api: Api<DynamicObject> = Api::namespaced_with(
        client.clone(),
        &crate::cluster::namespace(),
        &ApiResource::erase::<VolumeKind>(&()),
    );
    let volume = match volume_api.get_opt(&target.name).await {
        Ok(Some(obj)) => obj,
        Ok(None) => {
            return Err(refuse(
                StatusCode::NOT_FOUND,
                "volume_not_found",
                format!("no volume {name}"),
            ));
        }
        Err(e) => {
            tracing::warn!(error = %e, "volume lookup failed");
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "cluster_unavailable",
                "the cluster did not answer",
            ));
        }
    };
    let volume_value = serde_json::to_value(&volume).unwrap_or(Value::Null);
    let spec = volume_value.get("spec").cloned().unwrap_or(Value::Null);
    let catalog = spec
        .get("catalog")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    let grants = spec
        .get("grants")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let catalog_api = crate::admin_catalogs::catalogs_api(client);
    let owner = match catalog_api.get_opt(&catalog).await {
        Ok(Some(obj)) => {
            let v = serde_json::to_value(&obj).unwrap_or(Value::Null);
            v.get("spec")
                .and_then(|s| s.get("owner"))
                .and_then(Value::as_str)
                .map(str::to_string)
        }
        Ok(None) => None,
        Err(e) => {
            tracing::warn!(error = %e, "catalog lookup for volume owner failed");
            return Err(refuse(
                StatusCode::BAD_GATEWAY,
                "cluster_unavailable",
                "the cluster did not answer",
            ));
        }
    };
    let verbs = caller_verbs(identity, owner.as_deref(), &grants);
    if verbs.is_empty() {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "no_grant",
            format!("you have no grant on volume {name}"),
        ));
    }
    if !verbs.iter().any(|v| v == verb) {
        return Err(refuse(
            StatusCode::FORBIDDEN,
            "verb_missing",
            format!("your grant on volume {name} does not include {verb}"),
        ));
    }
    Ok(target)
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct VolumeFile {
    pub path: String,
    pub size: u64,
    pub last_modified: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct VolumeListing {
    pub prefix: String,
    pub folders: Vec<String>,
    pub files: Vec<VolumeFile>,
    pub next_cursor: Option<String>,
}

#[derive(Deserialize, Default)]
pub(crate) struct ListQuery {
    prefix: Option<String>,
    cursor: Option<String>,
    limit: Option<String>,
}

#[derive(Deserialize, Default)]
pub(crate) struct DownloadQuery {
    #[serde(default)]
    pub download: bool,
}

#[derive(Deserialize, Default)]
pub(crate) struct UploadQuery {
    #[serde(default)]
    pub overwrite: bool,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct UploadedFile {
    pub path: String,
    pub size: u64,
}

/// `GET /api/volumes/{name}/list`
#[utoipa::path(
    get,
    operation_id = "volume_files_list",
    path = "/api/volumes/{name}/list",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
        ("prefix" = Option<String>, Query, description = "Folder prefix relative to the volume"),
        ("cursor" = Option<String>, Query, description = "Opaque continuation token"),
        ("limit" = Option<u32>, Query, description = "Page size, 1 to 1000"),
    ),
    description = "List the files and folders of one volume. Paths are relative to the volume; the answer never carries the bucket, the volume's storage prefix or a signed URL. At most `limit` entries per page; `nextCursor` continues the listing.",
    responses(
        (status = 200, description = "The listing", body = VolumeListing),
        (status = 400, description = "Bad path, limit or cursor", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume", body = crate::openapi::ErrorResponse),
        (status = 409, description = "External storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage or cluster not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
#[allow(clippy::result_large_err)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
    Query(params): Query<ListQuery>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let prefix_raw = params.prefix.unwrap_or_default();
    let prefix = match clean_path(&prefix_raw, true) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };

    let limit: usize = match params.limit.as_deref() {
        None => 100,
        Some(s) => match s.parse::<usize>() {
            Ok(n) if (1..=1000).contains(&n) => n,
            _ => {
                return refuse(
                    StatusCode::BAD_REQUEST,
                    "bad_limit",
                    "limit must be between 1 and 1000",
                );
            }
        },
    };

    let cursor = params.cursor.unwrap_or_default();
    if !cursor.is_empty() && (cursor.len() > 1024 || cursor.chars().any(char::is_control)) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_cursor",
            "the cursor is not valid",
        );
    }

    let target = match authorize(&state, &identity, &name, "read").await {
        Ok(t) => t,
        Err(resp) => return resp,
    };

    let (http, bucket, credentials) = match resolve_s3(&state, &target) {
        Ok(resolved) => resolved,
        Err(resp) => return resp,
    };

    let mut action = bucket.list_objects_v2(Some(credentials));
    action.with_prefix(format!("{}{}", target.prefix, prefix));
    action.with_delimiter("/".to_string());
    action.with_max_keys(limit);
    if !cursor.is_empty() {
        action.with_continuation_token(cursor.clone());
    }
    let url = action.sign(PRESIGN_TTL);

    let response = match send_s3(http.get(url)).await {
        Ok(r) => r,
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    };
    let body = match response.text().await {
        Ok(b) => b,
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    };
    let page = match rusty_s3::actions::ListObjectsV2::parse_response(&body) {
        Ok(p) => p,
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    };

    let mut folders: Vec<String> = Vec::new();
    let mut files: Vec<VolumeFile> = Vec::new();
    for cp in page.common_prefixes {
        if !cp.prefix.starts_with(&target.prefix) {
            continue;
        }
        let rel = cp.prefix[target.prefix.len()..].to_string();
        if rel.is_empty() {
            continue;
        }
        if clean_path(&rel, true).is_err() {
            continue;
        }
        folders.push(rel);
    }
    for obj in page.contents {
        let key = obj.key;
        if !key.starts_with(&target.prefix) {
            continue;
        }
        if key.ends_with('/') {
            continue;
        }
        let rel = key[target.prefix.len()..].to_string();
        if rel.is_empty() {
            continue;
        }
        if clean_path(&rel, false).is_err() {
            continue;
        }
        files.push(VolumeFile {
            path: rel,
            size: obj.size.unwrap_or(0),
            last_modified: obj.last_modified,
        });
    }

    let next_cursor = page.next_continuation_token.filter(|s| !s.is_empty());

    Json(VolumeListing {
        prefix: prefix.clone(),
        folders,
        files,
        next_cursor,
    })
    .into_response()
}

/// `GET /api/volumes/{name}/files/{*path}`
async fn serve_file(
    state: &AppState,
    target: &Target,
    path: &str,
    download: bool,
    who: &Identity,
    action: &str,
) -> Response {
    let (http, bucket, credentials) = match resolve_s3(state, target) {
        Ok(resolved) => resolved,
        Err(resp) => return resp,
    };

    let key = format!("{}{}", target.prefix, path);
    let url = bucket.get_object(Some(credentials), &key).sign(PRESIGN_TTL);
    let response = match send_s3(http.get(url)).await {
        Ok(r) => r,
        Err(VolumeStoreError::Refused(404)) => {
            return refuse(
                StatusCode::NOT_FOUND,
                "file_not_found",
                format!("no file {path} in volume {}", target.name),
            );
        }
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    };

    let content_length = response.content_length();

    let (content_type, inline_flag) = served_type(path);
    let inline = inline_flag && !download;
    let disposition = disposition(path, inline);

    let body = axum::body::Body::from_stream(response.bytes_stream());

    let mut resp = axum::response::Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, content_type)
        .header(axum::http::header::CONTENT_DISPOSITION, disposition)
        .header("x-content-type-options", "nosniff")
        .header("content-security-policy", "default-src 'none'; sandbox")
        .header("cache-control", "no-store");
    if let Some(len) = content_length {
        resp = resp.header(axum::http::header::CONTENT_LENGTH, len);
    }
    let resp = resp.body(body).unwrap();

    crate::audit::volume_file_event(who, action, &target.name, path, content_length);

    resp
}

async fn store_file(
    state: &AppState,
    target: &Target,
    path: &str,
    overwrite: bool,
    request: Request,
    who: &Identity,
    action: &str,
) -> Response {
    let (http, bucket, credentials) = match resolve_s3(state, target) {
        Ok(resolved) => resolved,
        Err(resp) => return resp,
    };

    let body = match axum::body::to_bytes(request.into_body(), MAX_UPLOAD_BYTES + 1).await {
        Ok(b) if b.len() <= MAX_UPLOAD_BYTES => b.to_vec(),
        _ => {
            return refuse(
                StatusCode::PAYLOAD_TOO_LARGE,
                "too_large",
                "a file sent through Nova must be 25 MiB or smaller",
            );
        }
    };
    let n = body.len() as u64;

    if !overwrite {
        let key = format!("{}{}", target.prefix, path);
        let action = bucket.head_object(Some(credentials), &key);
        let url = action.sign(PRESIGN_TTL);
        match send_s3(http.head(url)).await {
            Ok(_) => {
                return refuse(
                    StatusCode::CONFLICT,
                    "file_exists",
                    format!(
                        "volume {} already has {}; send overwrite=true to replace it",
                        target.name, path
                    ),
                );
            }
            Err(VolumeStoreError::Refused(404)) => {}
            Err(_) => {
                return refuse(
                    StatusCode::BAD_GATEWAY,
                    "store_unavailable",
                    "the volume store did not answer",
                );
            }
        }
    }

    let key = format!("{}{}", target.prefix, path);
    let mut action_req = bucket.put_object(Some(credentials), &key);
    action_req
        .headers_mut()
        .insert("content-type", "application/octet-stream".to_string());
    let url = action_req.sign(PRESIGN_TTL);
    let request_builder = http
        .put(url)
        .header("content-type", "application/octet-stream")
        .body(body);
    match send_s3(request_builder).await {
        Ok(_) => {}
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    }

    crate::audit::volume_file_event(who, action, &target.name, path, Some(n));

    (
        StatusCode::CREATED,
        Json(UploadedFile {
            path: path.to_string(),
            size: n,
        }),
    )
        .into_response()
}

/// `GET /api/volumes/{name}/files/{*path}`
#[utoipa::path(
    get,
    operation_id = "volume_files_download",
    path = "/api/volumes/{name}/files/{path}",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
        ("path" = String, Path, description = "File path relative to the volume"),
        ("download" = Option<bool>, Query, description = "Force an attachment download"),
    ),
    description = "Download one file from a volume. The gateway decides the served content type from the lower-cased extension (plain text, CSV, JSON and raster images inline; everything else, including HTML, SVG, PDF and unknown types, is a download), sets X-Content-Type-Options: nosniff and a restrictive CSP, and streams the bytes. The stored object's Content-Type is never used.",
    responses(
        (status = 200, description = "The file bytes", content_type = "application/octet-stream"),
        (status = 400, description = "Bad path", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume or file", body = crate::openapi::ErrorResponse),
        (status = 409, description = "External storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn download(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path((name, path)): Path<(String, String)>,
    Query(params): Query<DownloadQuery>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let clean = match clean_path(&path, false) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    // Use the cleaned path for the key, but keep the original for the audit/headers?
    // The ticket uses `path` in key and audit. clean_path returns the same string when ok.
    let path = clean;

    let target = match authorize(&state, &identity, &name, "read").await {
        Ok(t) => t,
        Err(resp) => return resp,
    };

    serve_file(
        &state,
        &target,
        &path,
        params.download,
        &identity,
        "download",
    )
    .await
}

/// `PUT /api/volumes/{name}/files/{*path}`
#[utoipa::path(
    put,
    operation_id = "volume_files_upload",
    path = "/api/volumes/{name}/files/{path}",
    tag = "public",
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    params(
        ("name" = String, Path, description = "Volume name"),
        ("path" = String, Path, description = "File path relative to the volume"),
        ("overwrite" = Option<bool>, Query, description = "Replace an existing file (default false)"),
    ),
    description = "Upload one file (up to 25 MiB, MAX_UPLOAD_BYTES) into a volume. The stored object's content type is always application/octet-stream; the download decides the served type from the name. An existing file is replaced only with overwrite=true (409 file_exists otherwise). Audited as an upload with person, volume, path and size.",
    responses(
        (status = 201, description = "The uploaded file", body = UploadedFile),
        (status = 400, description = "Bad path", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume", body = crate::openapi::ErrorResponse),
        (status = 409, description = "File already exists, or external storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 413, description = "Larger than 25 MiB", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
#[allow(clippy::result_large_err)]
pub(crate) async fn upload(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path((name, path)): Path<(String, String)>,
    Query(query): Query<UploadQuery>,
    request: Request,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let clean = match clean_path(&path, false) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    let path = clean;

    let target = match authorize(&state, &identity, &name, "write").await {
        Ok(t) => t,
        Err(resp) => return resp,
    };

    store_file(
        &state,
        &target,
        &path,
        query.overwrite,
        request,
        &identity,
        "upload",
    )
    .await
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
struct LinkClaims {
    v: String,
    p: String,
    m: String,
    e: i64,
    s: String,
    n: String,
}

fn sign_link(key: &[u8; 32], claims: &LinkClaims) -> String {
    let json = serde_json::to_vec(claims).expect("link claims serialize");
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
    mac.update(&json);
    let tag = mac.finalize().into_bytes();
    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(&json),
        URL_SAFE_NO_PAD.encode(tag)
    )
}

fn open_link(key: &[u8; 32], token: &str, now: i64) -> Result<LinkClaims, &'static str> {
    if token.len() > 2048 {
        return Err("the link is too long");
    }
    let (body, sig) = token.split_once('.').ok_or("the link is malformed")?;
    if sig.contains('.') {
        return Err("the link is malformed");
    }
    let json = URL_SAFE_NO_PAD
        .decode(body)
        .map_err(|_| "the link is malformed")?;
    let tag = URL_SAFE_NO_PAD
        .decode(sig)
        .map_err(|_| "the link is malformed")?;
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
    mac.update(&json);
    mac.verify_slice(&tag)
        .map_err(|_| "the link signature does not match")?;
    let claims: LinkClaims =
        serde_json::from_slice(&json).map_err(|_| "the link claims do not parse")?;
    if claims.e <= now {
        return Err("the link has expired");
    }
    Ok(claims)
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PresignRequest {
    pub path: String,
    pub method: String,
    pub expires_in: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PresignAnswer {
    pub url: String,
    pub method: String,
    pub expires_at: String,
}

/// `POST /api/volumes/{name}/presign`
#[utoipa::path(
    post,
    operation_id = "volume_files_presign",
    path = "/api/volumes/{name}/presign",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
    ),
    request_body = PresignRequest,
    description = "Issue a short-lived link for one file that works without a session, for a tool that cannot sign in. The link points at Nova, not at the object store, and carries no object-store credential; it lives 300 s by default and 900 s at most, and a restart ends every link.",
    responses(
        (status = 200, description = "The link, on Nova's own host", body = PresignAnswer),
        (status = 400, description = "Bad path, method or expiry", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume", body = crate::openapi::ErrorResponse),
        (status = 409, description = "External storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage or cluster not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn presign(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
    Json(body): Json<PresignRequest>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let path = match clean_path(&body.path, false) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    let verb = match body.method.as_str() {
        "GET" => "read",
        "PUT" => "write",
        _ => {
            return refuse(
                StatusCode::BAD_REQUEST,
                "bad_method",
                "method must be GET or PUT",
            );
        }
    };
    let expires_in = body.expires_in.unwrap_or(300);
    if !(1..=900).contains(&expires_in) {
        return refuse(
            StatusCode::BAD_REQUEST,
            "bad_expiry",
            "expiresIn must be between 1 and 900 seconds",
        );
    }

    let target = match authorize(&state, &identity, &name, verb).await {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    if let Err(resp) = resolve_s3(&state, &target) {
        return resp;
    }

    let now = now_secs();
    let expiry = now + expires_in;
    let claims = LinkClaims {
        v: name.clone(),
        p: path.clone(),
        m: body.method.clone(),
        e: expiry,
        s: identity.sub.clone(),
        n: identity.display_name.clone(),
    };
    let token = sign_link(&state.volume_link_key, &claims);
    let expires_at = chrono::DateTime::from_timestamp(expiry, 0)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_default();

    crate::audit::volume_file_event(&identity, "presign", &target.name, &path, None);

    (
        StatusCode::OK,
        Json(PresignAnswer {
            url: format!("/api/volumes/{name}/presigned/{token}"),
            method: body.method,
            expires_at,
        }),
    )
        .into_response()
}

fn bad_link() -> Response {
    refuse(
        StatusCode::FORBIDDEN,
        "bad_link",
        "this link is not valid or has expired",
    )
}

async fn presigned(
    state: Arc<AppState>,
    name: String,
    token: String,
    method: &str,
    download: bool,
    overwrite: bool,
    request: Option<Request>,
) -> Response {
    let store_key = state.volume_link_key;
    let now = now_secs();
    let claims = match open_link(&store_key, &token, now) {
        Ok(c) => c,
        Err(_) => return bad_link(),
    };
    if claims.v != name || claims.m != method {
        return bad_link();
    }
    let target = match lookup(&state, &name).await {
        Ok(t) => t,
        Err(resp) => return resp,
    };
    if let Err(resp) = resolve_s3(&state, &target) {
        return resp;
    }
    let who = Identity {
        sub: claims.s.clone(),
        display_name: claims.n.clone(),
        email: None,
        name: None,
        groups: Vec::new(),
        roles: Vec::new(),
        groups_overage: false,
        is_admin: false,
    };
    if method == "GET" {
        serve_file(
            &state,
            &target,
            &claims.p,
            download,
            &who,
            "presigned-download",
        )
        .await
    } else {
        let request = match request {
            Some(r) => r,
            None => return bad_link(),
        };
        store_file(
            &state,
            &target,
            &claims.p,
            overwrite,
            request,
            &who,
            "presigned-upload",
        )
        .await
    }
}

/// `GET /api/volumes/{name}/presigned/{token}`
#[utoipa::path(
    get,
    operation_id = "volume_files_presigned_download",
    path = "/api/volumes/{name}/presigned/{token}",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
        ("token" = String, Path, description = "The HMAC token the presign route issued"),
        ("download" = Option<bool>, Query, description = "Force an attachment download"),
    ),
    description = "Download one file through a short-lived link that works without a session, for a tool that cannot sign in. The link points at Nova, not at the object store, and carries no object-store credential; it lives 900 s at most, and a restart ends every link.",
    responses(
        (status = 200, description = "The file bytes", content_type = "application/octet-stream"),
        (status = 400, description = "Bad path", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The link is not valid or has expired", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume or file", body = crate::openapi::ErrorResponse),
        (status = 409, description = "External storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn presigned_get(
    State(state): State<Arc<AppState>>,
    Path((name, token)): Path<(String, String)>,
    Query(params): Query<DownloadQuery>,
) -> Response {
    presigned(state, name, token, "GET", params.download, false, None).await
}

/// `PUT /api/volumes/{name}/presigned/{token}`
#[utoipa::path(
    put,
    operation_id = "volume_files_presigned_upload",
    path = "/api/volumes/{name}/presigned/{token}",
    tag = "public",
    request_body(content = Vec<u8>, content_type = "application/octet-stream"),
    params(
        ("name" = String, Path, description = "Volume name"),
        ("token" = String, Path, description = "The HMAC token the presign route issued"),
        ("overwrite" = Option<bool>, Query, description = "Replace an existing file (default false)"),
    ),
    description = "Upload one file through a short-lived link that works without a session, for a tool that cannot sign in. The link points at Nova, not at the object store, and carries no object-store credential; it lives 900 s at most, and a restart ends every link.",
    responses(
        (status = 201, description = "The uploaded file", body = UploadedFile),
        (status = 400, description = "Bad path", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The link is not valid or has expired", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume", body = crate::openapi::ErrorResponse),
        (status = 409, description = "File already exists, or external storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 413, description = "Larger than 25 MiB", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn presigned_put(
    State(state): State<Arc<AppState>>,
    Path((name, token)): Path<(String, String)>,
    Query(query): Query<UploadQuery>,
    request: Request,
) -> Response {
    presigned(
        state,
        name,
        token,
        "PUT",
        false,
        query.overwrite,
        Some(request),
    )
    .await
}

/// `DELETE /api/volumes/{name}/files/{*path}`
#[utoipa::path(
    delete,
    operation_id = "volume_files_delete",
    path = "/api/volumes/{name}/files/{path}",
    tag = "public",
    params(
        ("name" = String, Path, description = "Volume name"),
        ("path" = String, Path, description = "File path relative to the volume"),
    ),
    description = "Delete one file from a volume. Audited as a delete with person, volume and path.",
    responses(
        (status = 204, description = "Deleted"),
        (status = 400, description = "Bad path", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 403, description = "No grant or missing verb", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such volume or file", body = crate::openapi::ErrorResponse),
        (status = 409, description = "External storage connection unavailable", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The volume store or cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Volume storage not configured, or external credentials not available", body = crate::openapi::ErrorResponse),
    )
)]
#[allow(clippy::result_large_err)]
pub(crate) async fn remove(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path((name, path)): Path<(String, String)>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));

    let clean = match clean_path(&path, false) {
        Ok(p) => p,
        Err(msg) => return refuse(StatusCode::BAD_REQUEST, "bad_path", msg),
    };
    let path = clean;

    let target = match authorize(&state, &identity, &name, "write").await {
        Ok(t) => t,
        Err(resp) => return resp,
    };

    let (http, bucket, credentials) = match resolve_s3(&state, &target) {
        Ok(resolved) => resolved,
        Err(resp) => return resp,
    };

    let key = format!("{}{}", target.prefix, path);
    let action = bucket.head_object(Some(credentials), &key);
    let url = action.sign(PRESIGN_TTL);
    match send_s3(http.head(url)).await {
        Ok(_) => {}
        Err(VolumeStoreError::Refused(404)) => {
            return refuse(
                StatusCode::NOT_FOUND,
                "file_not_found",
                format!("no file {path} in volume {name}"),
            );
        }
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    }

    let action = bucket.delete_object(Some(credentials), &key);
    let url = action.sign(PRESIGN_TTL);
    match send_s3(http.delete(url)).await {
        Ok(_) => {}
        Err(_) => {
            return refuse(
                StatusCode::BAD_GATEWAY,
                "store_unavailable",
                "the volume store did not answer",
            );
        }
    }

    crate::audit::volume_file_event(&identity, "delete", &target.name, &path, None);

    StatusCode::NO_CONTENT.into_response()
}

pub(crate) fn store_unavailable() -> Response {
    refuse(
        StatusCode::BAD_GATEWAY,
        "store_unavailable",
        "the volume store did not answer",
    )
}

pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/volumes/{name}/list", get(list))
        .route("/volumes/{name}/presign", post(presign))
        .route(
            "/volumes/{name}/move",
            post(crate::volume_move::move_objects),
        )
        .route(
            "/volumes/{name}/files/{*path}",
            get(download).put(upload).delete(remove),
        )
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

pub(crate) fn public_router() -> Router<Arc<AppState>> {
    Router::new()
        .route(
            "/volumes/{name}/presigned/{token}",
            get(presigned_get).put(presigned_put),
        )
        .route_layer(axum::middleware::from_fn(crate::notebooks::no_store))
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::{Body, to_bytes};
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;

    use crate::auth::Principal;

    fn person(groups: &[&str]) -> Identity {
        Identity {
            sub: "person".to_string(),
            display_name: "person".to_string(),
            email: None,
            name: None,
            groups: groups.iter().map(|g| g.to_string()).collect(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: false,
        }
    }

    #[test]
    fn hostile_paths_are_refused() {
        for p in [
            "../x", "a/../b", "./a", "a//b", "/a", "a\\b", "a\u{0}b", "a\nb",
        ] {
            assert!(clean_path(p, true).is_err(), "folder accepted {p:?}");
            assert!(clean_path(p, false).is_err(), "file accepted {p:?}");
        }
        let long = "x".repeat(901);
        assert!(clean_path(&long, true).is_err());
        assert!(clean_path(&long, false).is_err());
        assert!(clean_path("a/", false).is_err());
        assert!(clean_path("a", true).is_err());
        for p in ["", "a/", "a/b/"] {
            assert!(clean_path(p, true).is_ok(), "folder refused {p:?}");
        }
        for p in ["a.csv", "a/b.csv", "spaces ok.csv"] {
            assert!(clean_path(p, false).is_ok(), "file refused {p:?}");
        }
    }

    // --- fake API server -----------------------------------------------

    async fn start_fake_api() -> kube::Client {
        start_fake_api_with(serde_json::json!({})).await
    }

    /// A fake API whose `connections` map names a `Connection` resource for each key.
    async fn start_fake_api_with(connections: Value) -> kube::Client {
        use axum::{Json, Router, routing::get};
        use serde_json::json;
        use std::collections::BTreeMap;

        async fn volume_handler(
            axum::extract::Path((_ns, name)): axum::extract::Path<(String, String)>,
        ) -> axum::response::Response {
            let external_volume = |name: &str, connection: &str, prefix: &str| {
                json!({
                    "metadata": { "name": name, "namespace": "stardelt" },
                    "spec": {
                        "catalog": "playground",
                        "purpose": "data",
                        "storage": { "external": { "connection": connection, "prefix": prefix } },
                        "grants": [
                            { "group": "visitors", "verbs": ["read", "write"] }
                        ]
                    }
                })
            };
            let body = match name.as_str() {
                "landing" => json!({
                    "metadata": { "name": "landing", "namespace": "stardelt" },
                    "spec": {
                        "catalog": "playground",
                        "purpose": "data",
                        "storage": { "managed": {} },
                        "grants": [
                            { "group": "stardelt-admins", "verbs": ["read", "write", "manage"] },
                            { "group": "visitors", "verbs": ["read", "write"] }
                        ]
                    }
                }),
                "emptycatalog" => json!({
                    "metadata": { "name": "emptycatalog", "namespace": "stardelt" },
                    "spec": {
                        "catalog": "",
                        "purpose": "data",
                        "storage": { "managed": {} },
                        "grants": [
                            { "group": "visitors", "verbs": ["read", "write"] }
                        ]
                    }
                }),
                "renamed" => json!({
                    "metadata": { "name": "landing", "namespace": "stardelt" },
                    "spec": {
                        "catalog": "playground",
                        "purpose": "data",
                        "storage": { "managed": {} },
                        "grants": [
                            { "group": "visitors", "verbs": ["read", "write"] }
                        ]
                    }
                }),
                "outside" => json!({
                    "metadata": { "name": "outside", "namespace": "stardelt" },
                    "spec": {
                        "catalog": "playground",
                        "purpose": "data",
                        "storage": { "external": {} },
                        "grants": [
                            { "group": "visitors", "verbs": ["read", "write"] }
                        ]
                    }
                }),
                "ext-volume" => external_volume("ext-volume", "customer-bucket", "team/files"),
                "ext-managed" => external_volume("ext-managed", "managed-bucket", "ext-managed"),
                "ext-default" => external_volume("ext-default", "default-conn", ""),
                "ext-us" => external_volume("ext-us", "default-region-conn", ""),
                "ext-virtual" => external_volume("ext-virtual", "virtual-conn", ""),
                "ext-wrong-group" => {
                    external_volume("ext-wrong-group", "wrong-group-conn", "wg-prefix")
                }
                "ext-non-s3" => external_volume("ext-non-s3", "pg-conn", "pg-prefix"),
                "ext-not-ready" => external_volume("ext-not-ready", "not-ready-conn", "nr-prefix"),
                "ext-missing-creds" => {
                    external_volume("ext-missing-creds", "no-creds-conn", "nc-prefix")
                }
                "reports" => json!({
                    "metadata": { "name": "reports", "namespace": "stardelt" },
                    "spec": {
                        "catalog": "playground",
                        "purpose": "data",
                        "storage": { "managed": {} },
                        "grants": [
                            { "group": "analysts", "verbs": ["read"] }
                        ]
                    }
                }),
                _ => {
                    return (
                        StatusCode::NOT_FOUND,
                        Json(json!({ "kind": "Status", "status": "Failure", "message": "not found", "code": 404 })),
                    )
                        .into_response();
                }
            };
            (StatusCode::OK, Json(body)).into_response()
        }

        async fn catalog_handler(
            axum::extract::Path((_ns, name)): axum::extract::Path<(String, String)>,
        ) -> axum::response::Response {
            if name != "playground" {
                return (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "kind": "Status", "status": "Failure", "message": "not found", "code": 404 })),
                )
                    .into_response();
            }
            (
                StatusCode::OK,
                Json(json!({
                    "metadata": { "name": "playground" },
                    "spec": { "owner": "demo" }
                })),
            )
                .into_response()
        }

        async fn connection_handler(
            axum::extract::State(connections): axum::extract::State<Arc<BTreeMap<String, Value>>>,
            axum::extract::Path((_ns, name)): axum::extract::Path<(String, String)>,
        ) -> axum::response::Response {
            match connections.get(&name) {
                Some(body) => (StatusCode::OK, Json(body.clone())).into_response(),
                None => (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "kind": "Status", "status": "Failure", "message": "not found", "code": 404 })),
                )
                    .into_response(),
            }
        }

        let connections: BTreeMap<String, Value> =
            serde_json::from_value(connections).unwrap_or_default();
        let app = Router::new()
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/volumes/{name}",
                get(volume_handler),
            )
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs/{name}",
                get(catalog_handler),
            )
            .route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/connections/{name}",
                get(connection_handler),
            )
            .with_state(Arc::new(connections));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let url = format!("http://{addr}").parse().unwrap();
        kube::Client::try_from(kube::Config::new(url)).expect("fake api client")
    }

    // --- fake S3 -------------------------------------------------------

    #[derive(Clone)]
    struct S3State {
        objects: Vec<(String, u64, String)>,
        bodies: std::collections::HashMap<String, Vec<u8>>,
        content_types: std::collections::HashMap<String, String>,
        /// When set to a source key, a copy from that key answers 200 OK with an `<Error>`
        /// XML body (with a namespace attribute), like S3 sometimes does
        /// (stardelt/stardelt#4144).
        fail_copy: Option<String>,
        /// When set to a source key, a copy writes the destination then answers 200 OK with
        /// an empty body (stardelt/stardelt#4144).
        empty_copy: Option<String>,
        /// When set to a source key, a copy answers 500 without writing the destination
        /// (stardelt/stardelt#4144).
        deny_copy: Option<String>,
        /// When set to a key, deleting that key answers 500 (stardelt/stardelt#4144).
        fail_delete: Option<String>,
        /// Requests handled, so a test can assert a folder move stays linear.
        requests: usize,
        /// When true, every list answer sets a continuation token (stardelt/stardelt#4144).
        truncate_list: bool,
    }

    fn upsert_object(objects: &mut Vec<(String, u64, String)>, key: &str, size: u64) {
        if let Some(entry) = objects.iter_mut().find(|(k, _, _)| k == key) {
            entry.1 = size;
        } else {
            objects.push((
                key.to_string(),
                size,
                "2026-12-29T00:00:00.000Z".to_string(),
            ));
        }
    }

    async fn start_fake_s3() -> (String, Arc<std::sync::Mutex<S3State>>) {
        use axum::{Router, extract::Query as AxQuery};

        #[derive(serde::Deserialize, Default)]
        struct Q {
            prefix: Option<String>,
            delimiter: Option<String>,
            #[serde(rename = "max-keys")]
            max_keys: Option<usize>,
            #[serde(rename = "continuation-token")]
            continuation_token: Option<String>,
            #[serde(rename = "X-Amz-SignedHeaders")]
            signed_headers: Option<String>,
        }

        async fn handler(
            axum::extract::State(state): axum::extract::State<Arc<std::sync::Mutex<S3State>>>,
            AxQuery(q): AxQuery<Q>,
            method: axum::http::Method,
            headers: axum::http::HeaderMap,
            uri: axum::http::Uri,
            body: axum::body::Bytes,
        ) -> axum::response::Response {
            state.lock().unwrap().requests += 1;
            let trimmed = uri.path().trim_start_matches('/');
            let (_bucket, rest) = trimmed.split_once('/').unwrap_or((trimmed, ""));
            if !rest.is_empty() {
                let key = percent_encoding::percent_decode_str(rest)
                    .decode_utf8_lossy()
                    .to_string();
                match method {
                    m if m == axum::http::Method::GET => {
                        let stored = state.lock().unwrap().bodies.get(&key).cloned();
                        return match stored {
                            Some(bytes) => (
                                StatusCode::OK,
                                [("content-type", "text/html"), ("x-amz-request-id", "fake")],
                                bytes,
                            )
                                .into_response(),
                            None => {
                                (StatusCode::NOT_FOUND, axum::body::Body::empty()).into_response()
                            }
                        };
                    }
                    m if m == axum::http::Method::HEAD => {
                        let st = state.lock().unwrap();
                        if st.bodies.contains_key(&key) {
                            let len = st.bodies.get(&key).map(|b| b.len()).unwrap_or(0);
                            return (
                                StatusCode::OK,
                                [
                                    ("content-length", len.to_string().as_str()),
                                    ("x-amz-request-id", "fake"),
                                ],
                            )
                                .into_response();
                        }
                        return (StatusCode::NOT_FOUND, axum::body::Body::empty()).into_response();
                    }
                    m if m == axum::http::Method::PUT => {
                        let mut st = state.lock().unwrap();
                        if let Some(source) = headers
                            .get("x-amz-copy-source")
                            .and_then(|v| v.to_str().ok())
                        {
                            // The copy source header must be part of the SigV4 presigned
                            // request, or real S3 rejects the copy (stardelt/stardelt#4144).
                            let signed = q.signed_headers.as_deref().unwrap_or("");
                            assert!(
                                signed
                                    .split(';')
                                    .any(|h| h.eq_ignore_ascii_case("x-amz-copy-source")),
                                "X-Amz-SignedHeaders must include x-amz-copy-source: {signed:?}"
                            );
                            assert_eq!(
                                headers.get("content-length").and_then(|v| v.to_str().ok()),
                                Some("0"),
                                "a copy request must send content-length 0"
                            );
                            let source = source.strip_prefix('/').unwrap_or(source);
                            let (_src_bucket, src_rest) =
                                source.split_once('/').unwrap_or((source, ""));
                            let src_key = percent_encoding::percent_decode_str(src_rest)
                                .decode_utf8_lossy()
                                .to_string();
                            if st.deny_copy.as_deref() == Some(src_key.as_str()) {
                                return (
                                    StatusCode::INTERNAL_SERVER_ERROR,
                                    [("content-type", "application/xml")],
                                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InternalError</Code><Message>injected refused copy</Message></Error>"
                                        .to_string(),
                                )
                                    .into_response();
                            }
                            if st.fail_copy.as_deref() == Some(src_key.as_str()) {
                                return (
                                    StatusCode::OK,
                                    [("content-type", "application/xml")],
                                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>InternalError</Code><Message>injected copy failure</Message></Error>"
                                        .to_string(),
                                )
                                    .into_response();
                            }
                            let empty_answer = st.empty_copy.as_deref() == Some(src_key.as_str());
                            let Some(bytes) = st.bodies.get(&src_key).cloned() else {
                                return (
                                    StatusCode::NOT_FOUND,
                                    [("content-type", "application/xml")],
                                    "<Error><Code>NoSuchKey</Code></Error>".to_string(),
                                )
                                    .into_response();
                            };
                            let ct = st
                                .content_types
                                .get(&src_key)
                                .cloned()
                                .unwrap_or_else(|| "application/octet-stream".to_string());
                            st.bodies.insert(key.clone(), bytes.clone());
                            st.content_types.insert(key.clone(), ct);
                            upsert_object(&mut st.objects, &key, bytes.len() as u64);
                            if empty_answer {
                                return (StatusCode::OK, axum::body::Body::empty()).into_response();
                            }
                            return (
                                StatusCode::OK,
                                [("content-type", "application/xml")],
                                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CopyObjectResult><ETag>\"fake\"</ETag><LastModified>2026-12-29T00:00:00.000Z</LastModified></CopyObjectResult>"
                                    .to_string(),
                            )
                                .into_response();
                        }
                        let ct = headers
                            .get("content-type")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("application/octet-stream")
                            .to_string();
                        st.bodies.insert(key.clone(), body.to_vec());
                        st.content_types.insert(key.clone(), ct);
                        upsert_object(&mut st.objects, &key, body.len() as u64);
                        return (StatusCode::OK, axum::body::Body::empty()).into_response();
                    }
                    m if m == axum::http::Method::DELETE => {
                        let mut st = state.lock().unwrap();
                        if st.fail_delete.as_deref() == Some(key.as_str()) {
                            return (StatusCode::INTERNAL_SERVER_ERROR, axum::body::Body::empty())
                                .into_response();
                        }
                        st.bodies.remove(&key);
                        st.content_types.remove(&key);
                        st.objects.retain(|(k, _, _)| k != &key);
                        return (StatusCode::NO_CONTENT, axum::body::Body::empty()).into_response();
                    }
                    _ => {
                        return (StatusCode::METHOD_NOT_ALLOWED, axum::body::Body::empty())
                            .into_response();
                    }
                }
            }
            let prefix = q.prefix.clone().unwrap_or_default();
            let delimiter = q.delimiter.clone().unwrap_or_default();
            let max_keys = q.max_keys.unwrap_or(1000).max(1);
            let offset: usize = q
                .continuation_token
                .as_deref()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);

            let objects = state.lock().unwrap().objects.clone();

            // Build entries: common prefixes (folders) first, then files, both sorted.
            let mut folders: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
            let mut files: Vec<(String, u64, String)> = Vec::new();
            for (key, size, lm) in &objects {
                if !key.starts_with(&prefix) {
                    continue;
                }
                let rest = &key[prefix.len()..];
                if rest.is_empty() {
                    continue;
                }
                if !delimiter.is_empty()
                    && let Some(pos) = rest.find(&delimiter)
                {
                    let folder = format!("{}{}", &rest[..pos + delimiter.len()], "");
                    let full = format!("{}{}", prefix, folder);
                    folders.insert(full);
                    continue;
                }
                // skip folder markers
                if key.ends_with('/') {
                    continue;
                }
                files.push((key.clone(), *size, lm.clone()));
            }
            let mut entries: Vec<(bool, String)> = Vec::new(); // (is_folder, full_key_or_prefix)
            for f in &folders {
                entries.push((true, f.clone()));
            }
            // sort folders already (BTreeSet), files sorted by key
            files.sort_by(|a, b| a.0.cmp(&b.0));
            for (k, _, _) in &files {
                entries.push((false, k.clone()));
            }

            let total = entries.len();
            let end = (offset + max_keys).min(total);
            let page = &entries[offset..end];
            let truncated = end < total || state.lock().unwrap().truncate_list;

            let mut xml = String::from(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
            );
            xml.push_str(&format!(
                "<Name>volumes</Name><Prefix>{}</Prefix><MaxKeys>{}</MaxKeys><IsTruncated>{}</IsTruncated>",
                xml_escape(&prefix),
                max_keys,
                truncated
            ));
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    end
                ));
            }
            for (is_folder, val) in page {
                if *is_folder {
                    xml.push_str(&format!(
                        "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
                        xml_escape(val)
                    ));
                } else {
                    // find size/lm
                    let (size, lm) = files
                        .iter()
                        .find(|(k, _, _)| k == val)
                        .map(|(_, s, l)| (*s, l.clone()))
                        .unwrap_or((0, String::new()));
                    xml.push_str(&format!(
                        "<Contents><Key>{}</Key><Size>{}</Size><LastModified>{}</LastModified></Contents>",
                        xml_escape(val),
                        size,
                        xml_escape(&lm)
                    ));
                }
            }
            xml.push_str("</ListBucketResult>");

            (StatusCode::OK, [("content-type", "application/xml")], xml).into_response()
        }

        fn xml_escape(v: &str) -> String {
            v.replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;")
        }

        let mut bodies = std::collections::HashMap::new();
        bodies.insert(
            "playground/landing/sample-orders.csv".to_string(),
            b"order_id,amount_eur\n1001,129.90\n".to_vec(),
        );
        bodies.insert(
            "playground/landing/x.html".to_string(),
            b"<script>alert(1)</script>".to_vec(),
        );
        bodies.insert(
            "base/team/files/report.csv".to_string(),
            b"id,value\n1,42\n".to_vec(),
        );
        bodies.insert(
            "base/team/files/sub/nested.txt".to_string(),
            b"nested".to_vec(),
        );
        bodies.insert(
            "shared/ext-managed/data.txt".to_string(),
            b"from customer".to_vec(),
        );
        let state = Arc::new(std::sync::Mutex::new(S3State {
            objects: vec![
                (
                    "playground/landing/sample-orders.csv".to_string(),
                    42,
                    "2026-12-01T00:00:00.000Z".to_string(),
                ),
                (
                    "playground/landing/raw/2026/a.csv".to_string(),
                    7,
                    "2026-12-02T00:00:00.000Z".to_string(),
                ),
                (
                    "base/team/files/report.csv".to_string(),
                    14,
                    "2026-12-03T00:00:00.000Z".to_string(),
                ),
                (
                    "base/team/files/sub/nested.txt".to_string(),
                    6,
                    "2026-12-04T00:00:00.000Z".to_string(),
                ),
                (
                    "shared/ext-managed/data.txt".to_string(),
                    13,
                    "2026-12-05T00:00:00.000Z".to_string(),
                ),
            ],
            bodies,
            content_types: std::collections::HashMap::new(),
            fail_copy: None,
            empty_copy: None,
            deny_copy: None,
            fail_delete: None,
            requests: 0,
            truncate_list: false,
        }));
        let app = Router::new()
            .fallback(axum::routing::any(handler))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), state)
    }

    async fn make_state(kube: kube::Client, s3_base: &str) -> Arc<AppState> {
        crate::router_tests::test_state_with_volumes(kube, s3_base, Some([7u8; 32]))
    }

    async fn send_request(
        state: Arc<AppState>,
        identity: Identity,
        uri: &str,
    ) -> (StatusCode, String, axum::http::HeaderMap) {
        let app = router()
            .layer(axum::middleware::from_fn(
                move |mut req: axum::http::Request<Body>, next: axum::middleware::Next| {
                    let id = identity.clone();
                    async move {
                        req.extensions_mut().insert(Principal {
                            identity: id,
                            via: "session",
                            access_token: None,
                            client_id: None,
                        });
                        next.run(req).await
                    }
                },
            ))
            .with_state(state);
        let response = app
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&bytes).to_string();
        (status, body, headers)
    }

    async fn send_with(
        state: Arc<AppState>,
        identity: Identity,
        method: &str,
        uri: &str,
        body: Vec<u8>,
    ) -> (StatusCode, String, axum::http::HeaderMap) {
        let app = router()
            .layer(axum::middleware::from_fn(
                move |mut req: axum::http::Request<Body>, next: axum::middleware::Next| {
                    let id = identity.clone();
                    async move {
                        req.extensions_mut().insert(Principal {
                            identity: id,
                            via: "session",
                            access_token: None,
                            client_id: None,
                        });
                        next.run(req).await
                    }
                },
            ))
            .with_state(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&bytes).to_string();
        (status, body, headers)
    }

    // --- external S3 connections ---------------------------------------

    /// Serialises tests that point `NOVA_VOLUME_KEYS_DIR` at their own credential directory.
    static KEYS_ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    /// Points `NOVA_VOLUME_KEYS_DIR` at a fresh directory holding the given
    /// `<connection>/{accessKeyId,secretAccessKey}` files; dropping restores the environment.
    struct KeysDir {
        dir: std::path::PathBuf,
        previous: Option<String>,
    }

    impl Drop for KeysDir {
        fn drop(&mut self) {
            unsafe {
                match &self.previous {
                    Some(value) => std::env::set_var("NOVA_VOLUME_KEYS_DIR", value),
                    None => std::env::remove_var("NOVA_VOLUME_KEYS_DIR"),
                }
            }
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn keys_dir(tag: &str, connections: &[(&str, &str, &str)]) -> KeysDir {
        let dir =
            std::env::temp_dir().join(format!("nova-volume-keys-{}-{tag}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        for (connection, access, secret) in connections {
            let base = dir.join(connection);
            std::fs::create_dir_all(&base).unwrap();
            std::fs::write(base.join("accessKeyId"), access).unwrap();
            std::fs::write(base.join("secretAccessKey"), secret).unwrap();
        }
        let previous = std::env::var("NOVA_VOLUME_KEYS_DIR").ok();
        unsafe {
            std::env::set_var("NOVA_VOLUME_KEYS_DIR", &dir);
        }
        KeysDir { dir, previous }
    }

    /// The projected credential pairs of every external connection expected to succeed.
    fn external_test_creds() -> Vec<(&'static str, &'static str, &'static str)> {
        vec![
            ("customer-bucket", "AK-CUSTOMER", "SK-CUSTOMER"),
            ("managed-bucket", "AK-MANAGED", "SK-MANAGED"),
            ("default-conn", "AK-DEFAULT", "SK-DEFAULT"),
            ("default-region-conn", "AK-US", "SK-US"),
            ("virtual-conn", "AK-VIRTUAL", "SK-VIRTUAL"),
        ]
    }

    /// The `Connection` resources the external-volume tests serve from the fake API.
    fn external_connections(endpoint: &str) -> serde_json::Value {
        use serde_json::json;
        let connection = |name: &str, spec: serde_json::Value, ready: bool| {
            json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Connection",
                "metadata": { "name": name, "namespace": "stardelt" },
                "spec": spec,
                "status": { "ready": ready },
            })
        };
        json!({
            "customer-bucket": connection(
                "customer-bucket",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": {
                        "bucket": "customer-bucket",
                        "endpoint": endpoint,
                        "region": "eu-central-1",
                        "prefix": "base/",
                    },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "managed-bucket": connection(
                "managed-bucket",
                json!({
                    "scope": "managed",
                    "usableBy": ["demo"],
                    "type": "s3",
                    "config": {
                        "bucket": "managed-bucket",
                        "endpoint": endpoint,
                        "prefix": "shared",
                        "pathStyle": "true",
                    },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "default-conn": connection(
                "default-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": { "bucket": "default-bucket", "region": "eu-west-9" },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "default-region-conn": connection(
                "default-region-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": { "bucket": "us-bucket" },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "virtual-conn": connection(
                "virtual-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": {
                        "bucket": "virtual-bucket",
                        "endpoint": "http://s3.example.test:9000",
                        "pathStyle": "false",
                    },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "wrong-group-conn": connection(
                "wrong-group-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "analytics",
                    "type": "s3",
                    "config": { "bucket": "wrong-bucket", "endpoint": endpoint, "prefix": "wg" },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
            "pg-conn": connection(
                "pg-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "postgresql",
                    "config": { "host": "db.example.test", "port": "5432", "database": "app" },
                    "secret": { "keys": ["user", "password"] },
                }),
                true,
            ),
            "not-ready-conn": connection(
                "not-ready-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": { "bucket": "not-ready-bucket", "endpoint": endpoint, "prefix": "nr" },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                false,
            ),
            "no-creds-conn": connection(
                "no-creds-conn",
                json!({
                    "scope": "group",
                    "ownerGroup": "demo",
                    "type": "s3",
                    "config": { "bucket": "no-creds-bucket", "endpoint": endpoint, "prefix": "nc" },
                    "secret": { "keys": ["accessKeyId", "secretAccessKey"] },
                }),
                true,
            ),
        })
    }

    fn assert_no_storage_leak(body: &str, needles: &[&str]) {
        for needle in needles {
            assert!(!body.contains(needle), "{needle} leaked in: {body}");
        }
    }

    #[tokio::test]
    async fn a_visitor_lists_the_landing_volume() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/list?limit=10",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v.get("prefix").unwrap().as_str().unwrap(), "");
        assert_eq!(v.get("folders").unwrap().as_array().unwrap(), &["raw/"]);
        let files = v.get("files").unwrap().as_array().unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(
            files[0].get("path").unwrap().as_str().unwrap(),
            "sample-orders.csv"
        );
        assert_eq!(files[0].get("size").unwrap().as_u64().unwrap(), 42);
        assert!(!body.contains("playground/"), "{body}");
        assert!(!body.contains("volumes"), "{body}");
    }

    #[tokio::test]
    async fn a_prefix_lists_one_folder_down() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/list?prefix=raw%2F",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v.get("prefix").unwrap().as_str().unwrap(), "raw/");
        assert_eq!(
            v.get("folders").unwrap().as_array().unwrap(),
            &["raw/2026/"]
        );
        assert!(
            v.get("files").unwrap().as_array().unwrap().is_empty(),
            "{body}"
        );
    }

    #[tokio::test]
    async fn a_group_without_a_grant_is_refused_when_listing() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) =
            send_request(state, person(&["sales"]), "/volumes/landing/list").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("\"code\":\"no_grant\""), "{body}");
    }

    #[tokio::test]
    async fn a_page_size_of_one_returns_a_cursor() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let (status, body, _) =
            send_request(state.clone(), id.clone(), "/volumes/landing/list?limit=1").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        // parse nextCursor
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let cursor = v
            .get("nextCursor")
            .and_then(|c| c.as_str())
            .expect("cursor");
        assert!(!cursor.is_empty());
        // second call
        let uri = format!("/volumes/landing/list?limit=10&cursor={}", cursor);
        let (status2, body2, _) = send_request(state, id, &uri).await;
        assert_eq!(status2, StatusCode::OK, "{body2}");
        let v2: serde_json::Value = serde_json::from_str(&body2).unwrap();
        // total files+folders 2, first page 1, rest 1
        let total = v2.get("files").unwrap().as_array().unwrap().len()
            + v2.get("folders").unwrap().as_array().unwrap().len();
        assert_eq!(total, 1, "{body2}");
    }

    #[tokio::test]
    async fn a_hostile_prefix_is_400_before_any_lookup() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/list?prefix=..%2F",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains("\"code\":\"bad_path\""), "{body}");
    }

    #[tokio::test]
    async fn an_unknown_volume_is_404() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) =
            send_request(state, person(&["visitors"]), "/volumes/no-such-volume/list").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("\"code\":\"volume_not_found\""), "{body}");
    }

    #[tokio::test]
    async fn an_external_volume_without_a_connection_is_409() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) =
            send_request(state, person(&["visitors"]), "/volumes/outside/list").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(
            body.contains("\"code\":\"external_connection_unavailable\""),
            "{body}"
        );
    }

    #[tokio::test]
    async fn no_store_is_503() {
        let kube = start_fake_api().await;
        let state = crate::router_tests::test_state_with_kube(kube);
        let (status, body, _) =
            send_request(state, person(&["visitors"]), "/volumes/landing/list").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert!(body.contains("\"code\":\"store_not_configured\""), "{body}");
    }

    #[tokio::test]
    async fn a_token_without_its_groups_is_403() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.groups_overage = true;
        let (status, body, _) = send_request(state, id, "/volumes/landing/list").await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("\"code\":\"groups_unknown\""), "{body}");
    }

    #[tokio::test]
    async fn the_answer_is_not_cached() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (_, _, headers) =
            send_request(state, person(&["visitors"]), "/volumes/landing/list").await;
        assert_eq!(
            headers.get("cache-control").unwrap().to_str().unwrap(),
            "no-store"
        );
    }

    #[tokio::test]
    async fn a_volume_name_that_is_not_an_object_name_is_404() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        for uri in [
            "/volumes/Landing/list",
            "/volumes/landing%2Fx/list",
            "/volumes/landing%3Fx/list",
        ] {
            let (status, body, _) = send_request(state.clone(), person(&["visitors"]), uri).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{uri}: {body}");
            assert!(
                body.contains("\"code\":\"volume_not_found\""),
                "{uri}: {body}"
            );
        }
    }

    #[tokio::test]
    async fn an_empty_catalog_volume_is_404() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) =
            send_request(state, person(&["visitors"]), "/volumes/emptycatalog/list").await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("\"code\":\"volume_not_found\""), "{body}");
    }

    #[tokio::test]
    async fn the_prefix_comes_from_the_volume_metadata() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/renamed/list?limit=10",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let files = v.get("files").unwrap().as_array().unwrap();
        assert_eq!(files.len(), 1, "{body}");
        assert_eq!(
            files[0].get("path").unwrap().as_str().unwrap(),
            "sample-orders.csv",
            "{body}"
        );
    }

    #[test]
    fn the_served_type_follows_the_allowlist() {
        let cases = [
            ("a.csv", "text/csv; charset=utf-8", true),
            ("A.CSV", "text/csv; charset=utf-8", true),
            ("x.json", "application/json", true),
            ("p.PNG", "image/png", true),
            ("notes.md", "text/plain; charset=utf-8", true),
            ("page.html", "application/octet-stream", false),
            ("logo.svg", "application/octet-stream", false),
            ("doc.pdf", "application/octet-stream", false),
            ("run.js", "application/octet-stream", false),
            ("noext", "application/octet-stream", false),
            ("a.csv.html", "application/octet-stream", false),
        ];
        for (name, ct, inline) in cases {
            let (got_ct, got_inline) = served_type(name);
            assert_eq!(got_ct, ct, "{name}");
            assert_eq!(got_inline, inline, "{name}");
        }
    }

    #[tokio::test]
    async fn a_visitor_downloads_a_csv_inline_with_nosniff() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "download-csv".to_string();
        id.display_name = "download-csv".to_string();
        let (status, body, headers) = send_request(
            state,
            id.clone(),
            "/volumes/landing/files/sample-orders.csv",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "order_id,amount_eur\n1001,129.90\n", "{body}");
        assert_eq!(
            headers.get("content-type").unwrap().to_str().unwrap(),
            "text/csv; charset=utf-8"
        );
        assert_eq!(
            headers
                .get("x-content-type-options")
                .unwrap()
                .to_str()
                .unwrap(),
            "nosniff"
        );
        let cd = headers
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cd.starts_with("inline"), "{cd}");
        assert!(headers.get("x-amz-request-id").is_none(), "x-amz leaked");
        let recs = crate::audit::volume_test_sink::take_for("download-csv");
        let rec = recs
            .iter()
            .find(|r| r.action == "download" && r.path == "sample-orders.csv")
            .expect("a download record");
        assert_eq!(rec.volume, "landing");
    }

    #[tokio::test]
    async fn download_true_forces_an_attachment() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (_, _, headers) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/files/sample-orders.csv?download=true",
        )
        .await;
        let cd = headers
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cd.starts_with("attachment"), "{cd}");
    }

    #[tokio::test]
    async fn stored_html_is_never_served_as_html() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, headers) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/files/x.html",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            headers.get("content-type").unwrap().to_str().unwrap(),
            "application/octet-stream"
        );
        let cd = headers
            .get("content-disposition")
            .unwrap()
            .to_str()
            .unwrap();
        assert!(cd.starts_with("attachment"), "{cd}");
    }

    #[tokio::test]
    async fn a_group_without_a_grant_is_refused_when_downloading() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["sales"]),
            "/volumes/landing/files/sample-orders.csv",
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("\"code\":\"no_grant\""), "{body}");
    }

    #[tokio::test]
    async fn a_missing_file_is_404() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/files/does-not-exist.csv",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("\"code\":\"file_not_found\""), "{body}");
    }

    #[tokio::test]
    async fn a_hostile_path_is_400_when_downloading() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/files/..%2Fx",
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains("\"code\":\"bad_path\""), "{body}");
    }

    #[tokio::test]
    async fn a_visitor_uploads_and_reads_back() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "upload-read".to_string();
        id.display_name = "upload-read".to_string();
        let (status, body, _) = send_with(
            state.clone(),
            id.clone(),
            "PUT",
            "/volumes/landing/files/qa/upload.txt",
            b"hello".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v.get("path").unwrap().as_str().unwrap(), "qa/upload.txt");
        assert_eq!(v.get("size").unwrap().as_u64().unwrap(), 5);
        {
            let st = s3_state.lock().unwrap();
            assert!(st.bodies.contains_key("playground/landing/qa/upload.txt"));
            assert_eq!(
                st.content_types
                    .get("playground/landing/qa/upload.txt")
                    .unwrap(),
                "application/octet-stream"
            );
        }
        let (status, body, _) = send_request(
            state.clone(),
            id.clone(),
            "/volumes/landing/files/qa/upload.txt",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "hello", "{body}");
        let recs = crate::audit::volume_test_sink::take_for("upload-read");
        assert!(recs.iter().any(|r| r.action == "upload"), "{recs:?}");
        assert!(recs.iter().any(|r| r.action == "download"), "{recs:?}");
    }

    #[tokio::test]
    async fn a_second_upload_needs_overwrite() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let (status, _, _) = send_with(
            state.clone(),
            id.clone(),
            "PUT",
            "/volumes/landing/files/qa/upload.txt",
            b"hello".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, body, _) = send_with(
            state.clone(),
            id.clone(),
            "PUT",
            "/volumes/landing/files/qa/upload.txt",
            b"hello".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(body.contains("\"code\":\"file_exists\""), "{body}");
        let (status, body, _) = send_with(
            state.clone(),
            id.clone(),
            "PUT",
            "/volumes/landing/files/qa/upload.txt?overwrite=true",
            b"hello".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
    }

    #[tokio::test]
    async fn a_read_only_group_may_not_upload() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["analysts"]);
        let (status, body, _) = send_with(
            state.clone(),
            id,
            "PUT",
            "/volumes/reports/files/x.txt",
            b"hi".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("\"code\":\"verb_missing\""), "{body}");
        let st = s3_state.lock().unwrap();
        assert!(!st.bodies.contains_key("playground/reports/x.txt"));
    }

    #[tokio::test]
    async fn a_group_without_a_grant_is_refused() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["sales"]);
        let (status, body, _) = send_with(
            state,
            id,
            "PUT",
            "/volumes/landing/files/x.txt",
            b"hi".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body.contains("\"code\":\"no_grant\""), "{body}");
    }

    #[tokio::test]
    async fn one_byte_over_the_cap_is_413() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let body = vec![0u8; MAX_UPLOAD_BYTES + 1];
        let (status, resp_body, _) =
            send_with(state, id, "PUT", "/volumes/landing/files/big.bin", body).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{resp_body}");
        assert!(resp_body.contains("\"code\":\"too_large\""), "{resp_body}");
        let st = s3_state.lock().unwrap();
        assert!(!st.bodies.contains_key("playground/landing/big.bin"));
    }

    #[tokio::test]
    async fn delete_removes_the_file_and_is_audited() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "delete-audit".to_string();
        id.display_name = "delete-audit".to_string();
        let (status, _, _) = send_with(
            state.clone(),
            id.clone(),
            "PUT",
            "/volumes/landing/files/qa/del.txt",
            b"bye".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
        let (status, body, _) = send_with(
            state.clone(),
            id.clone(),
            "DELETE",
            "/volumes/landing/files/qa/del.txt",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        {
            let st = s3_state.lock().unwrap();
            assert!(!st.bodies.contains_key("playground/landing/qa/del.txt"));
        }
        let recs = crate::audit::volume_test_sink::take_for("delete-audit");
        assert!(recs.iter().any(|r| r.action == "delete"), "{recs:?}");
        let (status, body, _) = send_with(
            state,
            id,
            "DELETE",
            "/volumes/landing/files/qa/del.txt",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(body.contains("\"code\":\"file_not_found\""), "{body}");
    }

    #[tokio::test]
    async fn a_hostile_path_is_400() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let (status, body, _) = send_with(
            state,
            id,
            "PUT",
            "/volumes/landing/files/..%2Fx",
            b"hi".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(body.contains("\"code\":\"bad_path\""), "{body}");
    }

    // --- move (stardelt/stardelt#4144) ---------------------------------

    fn seed_fake(state: &Arc<std::sync::Mutex<S3State>>, key: &str, bytes: &[u8]) {
        let mut st = state.lock().unwrap();
        st.bodies.insert(key.to_string(), bytes.to_vec());
        st.content_types
            .insert(key.to_string(), "application/octet-stream".to_string());
        upsert_object(&mut st.objects, key, bytes.len() as u64);
    }

    #[tokio::test]
    async fn move_a_file_copies_then_deletes_and_audits() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "move-file".to_string();
        id.display_name = "move-file".to_string();

        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "sample-orders.csv", "to": "renamed/orders.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["from"], "sample-orders.csv");
        assert_eq!(v["to"], "renamed/orders.csv");
        assert_eq!(
            v["moved"],
            serde_json::json!([{"from": "sample-orders.csv", "to": "renamed/orders.csv"}])
        );

        {
            let st = s3_state.lock().unwrap();
            assert!(
                !st.bodies
                    .contains_key("playground/landing/sample-orders.csv")
            );
            assert_eq!(
                st.bodies
                    .get("playground/landing/renamed/orders.csv")
                    .map(Vec::as_slice),
                Some(&b"order_id,amount_eur\n1001,129.90\n"[..])
            );
            assert!(
                !st.objects
                    .iter()
                    .any(|(k, _, _)| k == "playground/landing/sample-orders.csv")
            );
            assert!(
                st.objects
                    .iter()
                    .any(|(k, _, _)| k == "playground/landing/renamed/orders.csv")
            );
        }

        let (status, body, _) = send_request(
            state.clone(),
            person(&["visitors"]),
            "/volumes/landing/files/renamed/orders.csv",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "order_id,amount_eur\n1001,129.90\n");
        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/landing/files/sample-orders.csv",
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

        let recs = crate::audit::volume_move_test_sink::take_for("move-file");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].volume, "landing");
        assert_eq!(recs[0].from, "sample-orders.csv");
        assert_eq!(recs[0].to, "renamed/orders.csv");
        assert_eq!(recs[0].count, 1);
        assert_eq!(recs[0].actor, "move-file");
    }

    #[tokio::test]
    async fn move_a_file_with_spaces_encodes_the_copy_source() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/qa/a b.txt", b"hello");
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "qa/a b.txt", "to": "qa/c d.txt"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/qa/c d.txt")
                .map(Vec::as_slice),
            Some(&b"hello"[..])
        );
        assert!(!st.bodies.contains_key("playground/landing/qa/a b.txt"));
    }

    #[tokio::test]
    async fn move_a_file_refuses_an_existing_destination_unless_overwrite() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let (status, v, _) = send_json(
            state.clone(),
            id.clone(),
            "/volumes/landing/move",
            serde_json::json!({"from": "sample-orders.csv", "to": "x.html"}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["code"], "file_exists");
        {
            let st = s3_state.lock().unwrap();
            assert!(
                st.bodies
                    .contains_key("playground/landing/sample-orders.csv")
            );
            assert_eq!(
                st.bodies
                    .get("playground/landing/x.html")
                    .map(Vec::as_slice),
                Some(&b"<script>alert(1)</script>"[..])
            );
        }

        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "sample-orders.csv", "to": "x.html", "overwrite": true}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let st = s3_state.lock().unwrap();
        assert!(
            !st.bodies
                .contains_key("playground/landing/sample-orders.csv")
        );
        assert_eq!(
            st.bodies
                .get("playground/landing/x.html")
                .map(Vec::as_slice),
            Some(&b"order_id,amount_eur\n1001,129.90\n"[..])
        );
    }

    #[tokio::test]
    async fn move_validation_and_missing_sources() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);

        let (status, v, _) = send_json(
            state.clone(),
            id.clone(),
            "/volumes/landing/move",
            serde_json::json!({"from": "missing.csv", "to": "other.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{v}");
        assert_eq!(v["code"], "file_not_found");

        for body in [
            serde_json::json!({"from": "a.csv", "to": "folder/"}),
            serde_json::json!({"from": "folder/", "to": "a.csv"}),
            serde_json::json!({"from": "a.csv", "to": "a.csv"}),
            serde_json::json!({"from": "raw/", "to": "raw/"}),
            serde_json::json!({"from": "raw/", "to": "raw/inner/"}),
            serde_json::json!({"from": "", "to": ""}),
            serde_json::json!({"from": "", "to": "x/"}),
            serde_json::json!({"from": "../x", "to": "y"}),
            serde_json::json!({"from": "a/../b", "to": "c"}),
            serde_json::json!({"from": "a.csv", "to": "b/"}),
        ] {
            let (status, v, _) = send_json(
                state.clone(),
                id.clone(),
                "/volumes/landing/move",
                body.clone(),
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body} -> {v}");
            assert_eq!(v["code"], "bad_path", "{body} -> {v}");
        }
        assert!(
            s3_state
                .lock()
                .unwrap()
                .bodies
                .contains_key("playground/landing/sample-orders.csv"),
            "a refused move must leave the source alone"
        );
    }

    #[tokio::test]
    async fn move_a_folder_recursively_copies_every_object_and_audits() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/raw/2026/a.csv", b"a");
        seed_fake(&s3_state, "playground/landing/raw/top.txt", b"top");
        seed_fake(&s3_state, "playground/landing/raw/2026/b.csv", b"b");
        let mut id = person(&["visitors"]);
        id.sub = "move-folder".to_string();
        id.display_name = "move-folder".to_string();

        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "raw/", "to": "archive/raw/"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["from"], "raw/");
        assert_eq!(v["to"], "archive/raw/");
        let moved = v["moved"].as_array().unwrap();
        assert_eq!(moved.len(), 3, "{v}");
        for pair in moved {
            let from = pair["from"].as_str().unwrap();
            let to = pair["to"].as_str().unwrap();
            assert!(from.starts_with("raw/"), "{from}");
            assert!(to.starts_with("archive/raw/"), "{to}");
        }

        let st = s3_state.lock().unwrap();
        for (old, new, expected) in [
            (
                "playground/landing/raw/2026/a.csv",
                "playground/landing/archive/raw/2026/a.csv",
                &b"a"[..],
            ),
            (
                "playground/landing/raw/top.txt",
                "playground/landing/archive/raw/top.txt",
                &b"top"[..],
            ),
            (
                "playground/landing/raw/2026/b.csv",
                "playground/landing/archive/raw/2026/b.csv",
                &b"b"[..],
            ),
        ] {
            assert!(!st.bodies.contains_key(old), "{old} still exists");
            assert_eq!(st.bodies.get(new).map(Vec::as_slice), Some(expected));
            assert!(!st.objects.iter().any(|(k, _, _)| k == old));
            assert!(st.objects.iter().any(|(k, _, _)| k == new));
        }
        drop(st);

        let recs = crate::audit::volume_move_test_sink::take_for("move-folder");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].volume, "landing");
        assert_eq!(recs[0].from, "raw/");
        assert_eq!(recs[0].to, "archive/raw/");
        assert_eq!(recs[0].count, 3);
    }

    #[tokio::test]
    async fn move_a_missing_folder_is_404() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "nope/", "to": "other/"}),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{v}");
        assert_eq!(v["code"], "file_not_found");
    }

    #[tokio::test]
    async fn a_folder_move_at_the_200_object_cap_works_and_201_is_refused() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        {
            let mut st = s3_state.lock().unwrap();
            for i in 0..201 {
                let key = format!("playground/landing/many/f{i:03}.txt");
                st.bodies.insert(key.clone(), b"x".to_vec());
                upsert_object(&mut st.objects, &key, 1);
            }
        }
        let (status, v, _) = send_json(
            state.clone(),
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "many/", "to": "moved/"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["code"], "too_many_objects");
        {
            let st = s3_state.lock().unwrap();
            assert!(st.bodies.contains_key("playground/landing/many/f000.txt"));
            assert!(!st.bodies.contains_key("playground/landing/moved/f000.txt"));
        }

        // Remove one object so the folder holds exactly 200 and the move succeeds.
        {
            let mut st = s3_state.lock().unwrap();
            st.bodies.remove("playground/landing/many/f200.txt");
            st.objects
                .retain(|(k, _, _)| k != "playground/landing/many/f200.txt");
        }
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "many/", "to": "moved/"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v["moved"].as_array().unwrap().len(), 200);
        let st = s3_state.lock().unwrap();
        assert!(st.bodies.contains_key("playground/landing/moved/f000.txt"));
        assert!(!st.bodies.contains_key("playground/landing/many/f000.txt"));
        // One list for the refused 201 move, then list + 200 HEADs + 200 copies + 200 deletes.
        assert_eq!(
            st.requests, 602,
            "a 200-object move must stay linear in S3 calls"
        );
    }

    #[tokio::test]
    async fn folder_move_prechecks_collisions_before_copying() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"new-a");
        seed_fake(&s3_state, "playground/landing/src/b.txt", b"new-b");
        seed_fake(&s3_state, "playground/landing/dst/b.txt", b"old-b");
        let id = person(&["visitors"]);
        let (status, v, _) = send_json(
            state.clone(),
            id.clone(),
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/"}),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["code"], "file_exists");
        {
            let st = s3_state.lock().unwrap();
            assert!(st.bodies.contains_key("playground/landing/src/a.txt"));
            assert!(st.bodies.contains_key("playground/landing/src/b.txt"));
            assert!(!st.bodies.contains_key("playground/landing/dst/a.txt"));
            assert_eq!(
                st.bodies
                    .get("playground/landing/dst/b.txt")
                    .map(Vec::as_slice),
                Some(&b"old-b"[..]),
                "nothing may be copied before the collision check finishes"
            );
        }

        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/", "overwrite": true}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/dst/b.txt")
                .map(Vec::as_slice),
            Some(&b"new-b"[..])
        );
        assert_eq!(
            st.bodies
                .get("playground/landing/dst/a.txt")
                .map(Vec::as_slice),
            Some(&b"new-a"[..])
        );
        assert!(!st.bodies.contains_key("playground/landing/src/a.txt"));
        assert!(!st.bodies.contains_key("playground/landing/src/b.txt"));
    }

    #[tokio::test]
    async fn a_folder_move_validates_every_destination_path_before_copying() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let rel = format!("{}.txt", "r".repeat(820));
        seed_fake(&s3_state, &format!("playground/landing/f/{rel}"), b"x");
        let long_to = format!("{}/", "t".repeat(100));
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "f/", "to": long_to}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["code"], "bad_path");
        let st = s3_state.lock().unwrap();
        assert!(
            st.bodies
                .contains_key(&format!("playground/landing/f/{rel}"))
        );
    }

    #[tokio::test]
    async fn a_read_only_group_may_not_move() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, v, _) = send_json(
            state,
            person(&["analysts"]),
            "/volumes/reports/move",
            serde_json::json!({"from": "a.csv", "to": "b.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{v}");
        assert_eq!(v["code"], "verb_missing");
    }

    #[tokio::test]
    async fn a_mid_folder_failure_reports_move_partial_and_audits_the_moved_count() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"a");
        seed_fake(&s3_state, "playground/landing/src/b.txt", b"b");
        seed_fake(&s3_state, "playground/landing/src/c.txt", b"c");
        s3_state.lock().unwrap().fail_copy = Some("playground/landing/src/b.txt".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "move-partial".to_string();
        id.display_name = "move-partial".to_string();
        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial");
        assert_eq!(v["moved"], 1);
        assert_eq!(v["failed"], "src/b.txt");
        assert!(v["error"].as_str().is_some(), "{v}");

        let st = s3_state.lock().unwrap();
        assert!(st.bodies.contains_key("playground/landing/dst/a.txt"));
        assert!(!st.bodies.contains_key("playground/landing/src/a.txt"));
        assert!(st.bodies.contains_key("playground/landing/src/b.txt"));
        assert!(!st.bodies.contains_key("playground/landing/dst/b.txt"));
        assert!(st.bodies.contains_key("playground/landing/src/c.txt"));
        assert!(!st.bodies.contains_key("playground/landing/dst/c.txt"));
        drop(st);

        let recs = crate::audit::volume_move_test_sink::take_for("move-partial");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].volume, "landing");
        assert_eq!(recs[0].from, "src/");
        assert_eq!(recs[0].to, "dst/");
        assert_eq!(recs[0].count, 1);
    }

    #[tokio::test]
    async fn a_copy_that_answers_200_with_an_error_is_a_failure() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        s3_state.lock().unwrap().fail_copy =
            Some("playground/landing/sample-orders.csv".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "copy-error-200".to_string();
        id.display_name = "copy-error-200".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "sample-orders.csv", "to": "renamed.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial", "{v}");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "sample-orders.csv");
        let st = s3_state.lock().unwrap();
        assert!(
            st.bodies
                .contains_key("playground/landing/sample-orders.csv")
        );
        assert!(!st.bodies.contains_key("playground/landing/renamed.csv"));
        drop(st);
        let recs = crate::audit::volume_move_test_sink::take_for("copy-error-200");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_folder_move_into_its_parent_is_refused_before_copying() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/a/b/x.txt", b"x");
        seed_fake(&s3_state, "playground/landing/a/b/b/x.txt", b"nested");
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "a/b/", "to": "a/", "overwrite": true}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["code"], "bad_path");
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/a/b/x.txt")
                .map(Vec::as_slice),
            Some(&b"x"[..])
        );
        assert_eq!(
            st.bodies
                .get("playground/landing/a/b/b/x.txt")
                .map(Vec::as_slice),
            Some(&b"nested"[..]),
            "moving a folder into its parent must not overwrite its own sources"
        );
        assert!(!st.bodies.contains_key("playground/landing/a/x.txt"));
    }

    #[tokio::test]
    async fn an_empty_200_copy_body_is_refused_and_removes_the_orphan_destination() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src.txt", b"source");
        s3_state.lock().unwrap().empty_copy = Some("playground/landing/src.txt".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "empty-copy".to_string();
        id.display_name = "empty-copy".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src.txt", "to": "dst.txt"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial", "{v}");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "src.txt");
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/src.txt")
                .map(Vec::as_slice),
            Some(&b"source"[..])
        );
        assert!(
            !st.bodies.contains_key("playground/landing/dst.txt"),
            "an empty 200 copy answer must not leave an orphan destination"
        );
        drop(st);
        let recs = crate::audit::volume_move_test_sink::take_for("empty-copy");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_refused_copy_is_move_partial_and_leaves_no_orphan_destination() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src.txt", b"source");
        s3_state.lock().unwrap().deny_copy = Some("playground/landing/src.txt".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "denied-copy".to_string();
        id.display_name = "denied-copy".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src.txt", "to": "dst.txt"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial", "{v}");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "src.txt");
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/src.txt")
                .map(Vec::as_slice),
            Some(&b"source"[..])
        );
        assert!(!st.bodies.contains_key("playground/landing/dst.txt"));
        drop(st);
        let recs = crate::audit::volume_move_test_sink::take_for("denied-copy");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_file_overwrite_move_whose_delete_fails_keeps_the_replaced_destination() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/sample-orders.csv", b"new");
        seed_fake(&s3_state, "playground/landing/renamed.csv", b"old");
        s3_state.lock().unwrap().fail_delete =
            Some("playground/landing/sample-orders.csv".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "overwrite-delete-fails".to_string();
        id.display_name = "overwrite-delete-fails".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({
                "from": "sample-orders.csv",
                "to": "renamed.csv",
                "overwrite": true
            }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial", "{v}");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "sample-orders.csv");
        assert!(
            v["error"]
                .as_str()
                .is_some_and(|e| e.contains("existing renamed.csv was replaced")),
            "{v}"
        );
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/sample-orders.csv")
                .map(Vec::as_slice),
            Some(&b"new"[..])
        );
        assert_eq!(
            st.bodies
                .get("playground/landing/renamed.csv")
                .map(Vec::as_slice),
            Some(&b"new"[..]),
            "a destination that existed before overwrite must not be deleted on rollback"
        );
        drop(st);
        let recs = crate::audit::volume_move_test_sink::take_for("overwrite-delete-fails");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_folder_overwrite_move_whose_delete_fails_keeps_the_replaced_destination() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"new");
        seed_fake(&s3_state, "playground/landing/dst/a.txt", b"old");
        s3_state.lock().unwrap().fail_delete = Some("playground/landing/src/a.txt".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "folder-overwrite-delete-fails".to_string();
        id.display_name = "folder-overwrite-delete-fails".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/", "overwrite": true}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial", "{v}");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "src/a.txt");
        assert!(
            v["error"]
                .as_str()
                .is_some_and(|e| e.contains("existing dst/a.txt was replaced")),
            "{v}"
        );
        let st = s3_state.lock().unwrap();
        assert_eq!(
            st.bodies
                .get("playground/landing/src/a.txt")
                .map(Vec::as_slice),
            Some(&b"new"[..])
        );
        assert_eq!(
            st.bodies
                .get("playground/landing/dst/a.txt")
                .map(Vec::as_slice),
            Some(&b"new"[..]),
            "a folder overwrite must not delete a pre-existing destination on rollback"
        );
        drop(st);
        let recs = crate::audit::volume_move_test_sink::take_for("folder-overwrite-delete-fails");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_folder_move_refuses_a_key_with_an_unmovable_path_before_copying() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"a");
        seed_fake(&s3_state, "playground/landing/src/../escape.txt", b"bad");
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["code"], "bad_path");
        let st = s3_state.lock().unwrap();
        assert!(st.bodies.contains_key("playground/landing/src/a.txt"));
        assert!(!st.bodies.contains_key("playground/landing/dst/a.txt"));
        assert!(
            st.bodies
                .contains_key("playground/landing/src/../escape.txt")
        );
    }

    #[tokio::test]
    async fn a_file_move_whose_delete_fails_reports_move_partial_and_audits_zero() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        s3_state.lock().unwrap().fail_delete =
            Some("playground/landing/sample-orders.csv".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "move-delete-fails".to_string();
        id.display_name = "move-delete-fails".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "sample-orders.csv", "to": "renamed.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial");
        assert_eq!(v["moved"], 0);
        assert_eq!(v["failed"], "sample-orders.csv");
        let st = s3_state.lock().unwrap();
        assert!(
            st.bodies
                .contains_key("playground/landing/sample-orders.csv")
        );
        assert!(
            !st.bodies.contains_key("playground/landing/renamed.csv"),
            "a delete failure must roll back the destination copy"
        );
        drop(st);

        let recs = crate::audit::volume_move_test_sink::take_for("move-delete-fails");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].volume, "landing");
        assert_eq!(recs[0].from, "sample-orders.csv");
        assert_eq!(recs[0].to, "renamed.csv");
        assert_eq!(recs[0].count, 0);
    }

    #[tokio::test]
    async fn a_folder_move_whose_delete_fails_rolls_back_and_reports_move_partial() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"a");
        seed_fake(&s3_state, "playground/landing/src/b.txt", b"b");
        seed_fake(&s3_state, "playground/landing/src/c.txt", b"c");
        s3_state.lock().unwrap().fail_delete = Some("playground/landing/src/b.txt".to_string());
        let mut id = person(&["visitors"]);
        id.sub = "folder-delete-fails".to_string();
        id.display_name = "folder-delete-fails".to_string();
        let (status, v, _) = send_json(
            state,
            id,
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_GATEWAY, "{v}");
        assert_eq!(v["code"], "move_partial");
        assert_eq!(v["moved"], 1);
        assert_eq!(v["failed"], "src/b.txt");
        let st = s3_state.lock().unwrap();
        assert!(st.bodies.contains_key("playground/landing/dst/a.txt"));
        assert!(!st.bodies.contains_key("playground/landing/src/a.txt"));
        assert!(st.bodies.contains_key("playground/landing/src/b.txt"));
        assert!(
            !st.bodies.contains_key("playground/landing/dst/b.txt"),
            "a folder delete failure must roll back the destination copy"
        );
        assert!(st.bodies.contains_key("playground/landing/src/c.txt"));
        assert!(!st.bodies.contains_key("playground/landing/dst/c.txt"));
        drop(st);

        let recs = crate::audit::volume_move_test_sink::take_for("folder-delete-fails");
        assert_eq!(recs.len(), 1, "{recs:?}");
        assert_eq!(recs[0].count, 1);
    }

    #[tokio::test]
    async fn a_folder_move_with_a_truncated_listing_is_refused() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        seed_fake(&s3_state, "playground/landing/src/a.txt", b"a");
        seed_fake(&s3_state, "playground/landing/src/b.txt", b"b");
        s3_state.lock().unwrap().truncate_list = true;
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/landing/move",
            serde_json::json!({"from": "src/", "to": "dst/"}),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        assert_eq!(v["code"], "too_many_objects");
        let st = s3_state.lock().unwrap();
        assert!(st.bodies.contains_key("playground/landing/src/a.txt"));
        assert!(!st.bodies.contains_key("playground/landing/dst/a.txt"));
    }

    #[tokio::test]
    async fn an_external_volume_moves_a_file() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("move", &external_test_creds());
        let (s3_base, s3_state) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = make_state(kube, &s3_base).await;
        let (status, v, _) = send_json(
            state,
            person(&["visitors"]),
            "/volumes/ext-volume/move",
            serde_json::json!({"from": "report.csv", "to": "moved/report.csv"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let text = v.to_string();
        for leak in [
            "customer-bucket",
            "base/team/files",
            "AK-CUSTOMER",
            "SK-CUSTOMER",
        ] {
            assert!(!text.contains(leak), "leaked {leak}: {text}");
        }
        let st = s3_state.lock().unwrap();
        assert!(!st.bodies.contains_key("base/team/files/report.csv"));
        assert_eq!(
            st.bodies
                .get("base/team/files/moved/report.csv")
                .map(Vec::as_slice),
            Some(&b"id,value\n1,42\n"[..])
        );
    }

    // --- presigned links (slice d) -------------------------------------

    fn link_key() -> [u8; 32] {
        [7u8; 32]
    }

    fn link_claims(method: &str) -> LinkClaims {
        LinkClaims {
            v: "landing".to_string(),
            p: "qa/link.csv".to_string(),
            m: method.to_string(),
            e: now_secs() + 300,
            s: "person".to_string(),
            n: "person".to_string(),
        }
    }

    #[test]
    fn a_signed_link_verifies_for_its_method() {
        for method in ["GET", "PUT"] {
            let token = sign_link(&link_key(), &link_claims(method));
            assert!(token.len() <= 2048, "token too long");
            let back = open_link(&link_key(), &token, now_secs()).unwrap();
            assert_eq!(back.m, method);
            assert_eq!(back.v, "landing");
            assert_eq!(back.p, "qa/link.csv");
        }
    }

    #[test]
    fn a_forged_or_tampered_link_does_not_verify() {
        let token = sign_link(&link_key(), &link_claims("GET"));
        // Wrong key: the signature does not match.
        assert!(open_link(&[9u8; 32], &token, now_secs()).is_err());
        // Flipped body byte: the signature does not match.
        let mut tampered = token.clone();
        tampered.replace_range(0..1, if &token[0..1] == "A" { "B" } else { "A" });
        assert!(open_link(&link_key(), &tampered, now_secs()).is_err());
        // No dot, or two dots: malformed.
        assert!(open_link(&link_key(), "nodot", now_secs()).is_err());
        assert!(open_link(&link_key(), "a.b.c", now_secs()).is_err());
    }

    #[test]
    fn an_expired_or_overlong_link_does_not_verify() {
        let mut claims = link_claims("GET");
        claims.e = now_secs() - 1;
        let token = sign_link(&link_key(), &claims);
        assert!(open_link(&link_key(), &token, now_secs()).is_err());
        let long = format!("{}.{}", "A".repeat(2048), "B");
        assert!(long.len() > 2048);
        assert!(open_link(&link_key(), &long, now_secs()).is_err());
    }

    async fn send_json(
        state: Arc<AppState>,
        identity: Identity,
        uri: &str,
        body: serde_json::Value,
    ) -> (StatusCode, serde_json::Value, axum::http::HeaderMap) {
        let app = router()
            .layer(axum::middleware::from_fn(
                move |mut req: axum::http::Request<Body>, next: axum::middleware::Next| {
                    let id = identity.clone();
                    async move {
                        req.extensions_mut().insert(Principal {
                            identity: id,
                            via: "session",
                            access_token: None,
                            client_id: None,
                        });
                        next.run(req).await
                    }
                },
            ))
            .with_state(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(uri)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap_or_default();
        (status, value, headers)
    }

    async fn send_public(
        state: Arc<AppState>,
        method: &str,
        uri: &str,
        body: Vec<u8>,
    ) -> (StatusCode, Vec<u8>, axum::http::HeaderMap) {
        let app = public_router().with_state(state);
        let response = app
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, bytes.to_vec(), headers)
    }

    fn token_of(url: &str) -> String {
        url.rsplit('/').next().unwrap_or_default().to_string()
    }

    #[tokio::test]
    async fn presign_defaults_to_300s_and_caps_at_900s() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let id = person(&["visitors"]);
        let before = now_secs();
        let (status, v, _) = send_json(
            state.clone(),
            id.clone(),
            "/volumes/landing/presign",
            serde_json::json!({"path": "qa/link.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        assert_eq!(v.get("method").unwrap().as_str().unwrap(), "GET");
        let url = v.get("url").unwrap().as_str().unwrap();
        assert!(url.starts_with("/api/volumes/landing/presigned/"), "{url}");
        assert!(!url.contains("http"), "{url}");
        let expiry: chrono::DateTime<chrono::Utc> = v
            .get("expiresAt")
            .unwrap()
            .as_str()
            .unwrap()
            .parse()
            .unwrap();
        assert!(
            (299..=302).contains(&(expiry.timestamp() - before)),
            "{expiry:?}"
        );
        // 900 s is the most a caller may ask for; 901 s and 0 s are 400.
        let (status, _, _) = send_json(
            state.clone(),
            id.clone(),
            "/volumes/landing/presign",
            serde_json::json!({"path": "qa/link.csv", "method": "GET", "expiresIn": 900}),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        for bad in [
            serde_json::json!({"path": "qa/link.csv", "method": "GET", "expiresIn": 901}),
            serde_json::json!({"path": "qa/link.csv", "method": "GET", "expiresIn": 0}),
            serde_json::json!({"path": "qa/link.csv", "method": "POST"}),
            serde_json::json!({"path": "../x", "method": "GET"}),
        ] {
            let (status, v, _) =
                send_json(state.clone(), id.clone(), "/volumes/landing/presign", bad).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{v}");
        }
        // No grant, no link.
        let (status, v, _) = send_json(
            state,
            person(&["sales"]),
            "/volumes/landing/presign",
            serde_json::json!({"path": "qa/link.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{v}");
        assert_eq!(v.get("code").unwrap().as_str().unwrap(), "no_grant");
    }

    #[tokio::test]
    async fn a_presigned_download_needs_no_session_and_is_audited() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "link-download".to_string();
        id.display_name = "link-download".to_string();
        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/presign",
            serde_json::json!({"path": "sample-orders.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let uri = v
            .get("url")
            .unwrap()
            .as_str()
            .unwrap()
            .strip_prefix("/api")
            .unwrap()
            .to_string();
        let (status, body, headers) = send_public(state, "GET", &uri, Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(body, b"order_id,amount_eur\n1001,129.90\n");
        assert_eq!(
            headers.get("cache-control").unwrap().to_str().unwrap(),
            "no-store"
        );
        let recs = crate::audit::volume_test_sink::take_for("link-download");
        assert!(recs.iter().any(|r| r.action == "presign"), "{recs:?}");
        let got = recs
            .iter()
            .find(|r| r.action == "presigned-download")
            .expect("a presigned-download record");
        assert_eq!(got.volume, "landing");
        assert_eq!(got.path, "sample-orders.csv");
    }

    #[tokio::test]
    async fn a_presigned_upload_writes_and_a_wrong_method_link_is_403() {
        let kube = start_fake_api().await;
        let (s3_base, s3_state) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let mut id = person(&["visitors"]);
        id.sub = "link-upload".to_string();
        id.display_name = "link-upload".to_string();
        let (status, v, _) = send_json(
            state.clone(),
            id,
            "/volumes/landing/presign",
            serde_json::json!({"path": "qa/via-link.txt", "method": "PUT"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let uri = v
            .get("url")
            .unwrap()
            .as_str()
            .unwrap()
            .strip_prefix("/api")
            .unwrap()
            .to_string();
        let (status, body, _) =
            send_public(state.clone(), "PUT", &uri, b"through the link".to_vec()).await;
        assert_eq!(
            status,
            StatusCode::CREATED,
            "{}",
            String::from_utf8_lossy(&body)
        );
        {
            let st = s3_state.lock().unwrap();
            assert!(st.bodies.contains_key("playground/landing/qa/via-link.txt"));
        }
        // The PUT link does not download.
        let (status, body, _) = send_public(state.clone(), "GET", &uri, Vec::new()).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert!(String::from_utf8_lossy(&body).contains("\"code\":\"bad_link\""));
        let recs = crate::audit::volume_test_sink::take_for("link-upload");
        assert!(recs.iter().any(|r| r.action == "presign"), "{recs:?}");
        assert!(
            recs.iter().any(|r| r.action == "presigned-upload"),
            "{recs:?}"
        );
    }

    #[tokio::test]
    async fn a_link_for_another_volume_or_a_forgery_is_403() {
        let kube = start_fake_api().await;
        let (s3_base, _) = start_fake_s3().await;
        let state = make_state(kube, &s3_base).await;
        let (status, v, _) = send_json(
            state.clone(),
            person(&["visitors"]),
            "/volumes/landing/presign",
            serde_json::json!({"path": "sample-orders.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{v}");
        let token = token_of(v.get("url").unwrap().as_str().unwrap());
        // Same token under another volume's name: the claims do not match.
        let uri = format!("/volumes/reports/presigned/{token}");
        let (status, body, _) = send_public(state.clone(), "GET", &uri, Vec::new()).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{}",
            String::from_utf8_lossy(&body)
        );
        // A forged token that was never signed: the signature does not match.
        let uri = format!("/volumes/landing/presigned/{token}x");
        let (status, body, _) = send_public(state.clone(), "GET", &uri, Vec::new()).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{}",
            String::from_utf8_lossy(&body)
        );
        assert!(String::from_utf8_lossy(&body).contains("\"code\":\"bad_link\""));
        // An overlong token never reaches verification.
        let uri = format!("/volumes/landing/presigned/{}", "A".repeat(2049));
        let (status, body, _) = send_public(state, "GET", &uri, Vec::new()).await;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "{}",
            String::from_utf8_lossy(&body)
        );
    }

    // --- external S3 volumes ------------------------------------------

    #[tokio::test]
    async fn an_external_volume_lists_downloads_uploads_deletes_and_presigns() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("full", &external_test_creds());
        let (s3_base, s3_state) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = make_state(kube, &s3_base).await;
        let leaks = [
            "customer-bucket",
            s3_base.as_str(),
            "base/team/files",
            "team/files",
            "AK-CUSTOMER",
            "SK-CUSTOMER",
        ];

        let (status, list_body, _) = send_request(
            state.clone(),
            person(&["visitors"]),
            "/volumes/ext-volume/list?limit=10",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{list_body}");
        assert_no_storage_leak(&list_body, &leaks);
        let v: serde_json::Value = serde_json::from_str(&list_body).unwrap();
        assert_eq!(v.get("prefix").unwrap().as_str().unwrap(), "");
        assert_eq!(
            v.get("folders").unwrap().as_array().unwrap(),
            &[serde_json::json!("sub/")]
        );
        let files = v.get("files").unwrap().as_array().unwrap();
        assert_eq!(files.len(), 1, "{list_body}");
        assert_eq!(files[0]["path"], "report.csv");

        let (status, download_body, _) = send_request(
            state.clone(),
            person(&["visitors"]),
            "/volumes/ext-volume/files/report.csv",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{download_body}");
        assert_eq!(download_body, "id,value\n1,42\n");

        let uploader = person(&["visitors"]);
        let (status, upload_body, _) = send_with(
            state.clone(),
            uploader.clone(),
            "PUT",
            "/volumes/ext-volume/files/out/new.txt",
            b"hello external".to_vec(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{upload_body}");
        assert_no_storage_leak(&upload_body, &leaks);
        {
            let st = s3_state.lock().unwrap();
            assert_eq!(
                st.bodies
                    .get("base/team/files/out/new.txt")
                    .map(Vec::as_slice),
                Some(&b"hello external"[..]),
                "the upload did not land under the joined prefix"
            );
        }
        let (status, body, _) = send_request(
            state.clone(),
            uploader.clone(),
            "/volumes/ext-volume/files/out/new.txt",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "hello external");

        let (status, delete_body, _) = send_with(
            state.clone(),
            uploader.clone(),
            "DELETE",
            "/volumes/ext-volume/files/out/new.txt",
            Vec::new(),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{delete_body}");
        assert!(
            !s3_state
                .lock()
                .unwrap()
                .bodies
                .contains_key("base/team/files/out/new.txt")
        );

        let (status, presign, _) = send_json(
            state.clone(),
            uploader,
            "/volumes/ext-volume/presign",
            serde_json::json!({"path": "report.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{presign}");
        let presign_text = presign.to_string();
        assert_no_storage_leak(&presign_text, &leaks);
        let url = presign["url"].as_str().unwrap();
        assert!(
            url.starts_with("/api/volumes/ext-volume/presigned/"),
            "{url}"
        );
        assert!(!url.contains("http"), "{url}");
        let (status, body, _) =
            send_public(state, "GET", url.strip_prefix("/api").unwrap(), Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(body, b"id,value\n1,42\n");
        assert_no_storage_leak(&String::from_utf8_lossy(&body), &leaks);
    }

    #[tokio::test]
    async fn a_managed_external_connection_serves_the_volume_through_the_gateway() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("managed", &external_test_creds());
        let (s3_base, _) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = make_state(kube, &s3_base).await;
        let leaks = [
            "managed-bucket",
            "shared/ext-managed",
            "ext-managed",
            "AK-MANAGED",
            "SK-MANAGED",
        ];
        // `ext-managed` is the volume name, so do not treat it as a storage prefix leak.
        let leaks = &leaks[..2]
            .iter()
            .chain(&leaks[3..])
            .copied()
            .collect::<Vec<_>>();

        let (status, list_body, _) = send_request(
            state.clone(),
            person(&["visitors"]),
            "/volumes/ext-managed/list",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{list_body}");
        assert_no_storage_leak(&list_body, leaks);
        let v: serde_json::Value = serde_json::from_str(&list_body).unwrap();
        let files = v.get("files").unwrap().as_array().unwrap();
        assert_eq!(files.len(), 1, "{list_body}");
        assert_eq!(files[0]["path"], "data.txt");

        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/ext-managed/files/data.txt",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, "from customer");
        assert_no_storage_leak(&body, leaks);
    }

    #[tokio::test]
    async fn external_buckets_honour_region_endpoint_and_path_style() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("bucket-style", &external_test_creds());
        let (s3_base, _) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = make_state(kube, &s3_base).await;

        let default = lookup(&state, "ext-default").await.expect("default target");
        let TargetBackend::External { bucket, .. } = &default.backend else {
            panic!("expected an external backend");
        };
        assert_eq!(bucket.name(), "default-bucket");
        assert_eq!(bucket.region(), "eu-west-9");
        assert_eq!(bucket.base_url().scheme(), "https");
        assert_eq!(
            bucket.base_url().host_str(),
            Some("default-bucket.s3.eu-west-9.amazonaws.com")
        );
        assert_eq!(bucket.base_url().path(), "/");

        let us = lookup(&state, "ext-us").await.expect("us target");
        let TargetBackend::External { bucket, .. } = &us.backend else {
            panic!("expected an external backend");
        };
        assert_eq!(bucket.region(), "us-east-1");
        assert_eq!(
            bucket.base_url().host_str(),
            Some("us-bucket.s3.us-east-1.amazonaws.com")
        );

        // A custom endpoint without pathStyle defaults to path addressing.
        let path = lookup(&state, "ext-volume").await.expect("path target");
        let TargetBackend::External { bucket, .. } = &path.backend else {
            panic!("expected an external backend");
        };
        assert_eq!(
            bucket.base_url().path(),
            "/customer-bucket/",
            "{:?}",
            bucket.base_url()
        );

        // pathStyle=false uses the bucket as a virtual host.
        let virtual_host = lookup(&state, "ext-virtual").await.expect("virtual target");
        let TargetBackend::External { bucket, .. } = &virtual_host.backend else {
            panic!("expected an external backend");
        };
        assert_eq!(
            bucket.base_url().host_str(),
            Some("virtual-bucket.s3.example.test")
        );
        assert_eq!(bucket.base_url().path(), "/");
    }

    #[tokio::test]
    async fn refused_external_connections_are_generic_and_leak_nothing() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("refusals", &[]);
        let (s3_base, _) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = make_state(kube, &s3_base).await;

        for (volume, leaks) in [
            (
                "ext-wrong-group",
                vec!["wrong-group-conn", "wrong-bucket", "wg-prefix", "analytics"],
            ),
            (
                "ext-non-s3",
                vec!["pg-conn", "pg-prefix", "postgresql", "db.example.test"],
            ),
            (
                "ext-not-ready",
                vec![
                    "not-ready-conn",
                    "not-ready-bucket",
                    "nr-prefix",
                    "not synced",
                ],
            ),
        ] {
            let (status, body, _) = send_request(
                state.clone(),
                person(&["visitors"]),
                &format!("/volumes/{volume}/list"),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{volume}: {body}");
            let v: serde_json::Value = serde_json::from_str(&body).unwrap();
            assert_eq!(v["code"], "external_connection_unavailable", "{volume}");
            assert_no_storage_leak(&body, &leaks);
            assert_no_storage_leak(&body, &[s3_base.as_str()]);

            // Writes and presign links get the same generic refusal.
            let (status, body, _) = send_with(
                state.clone(),
                person(&["visitors"]),
                "PUT",
                &format!("/volumes/{volume}/files/x.txt"),
                b"hi".to_vec(),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{volume} put: {body}");
            assert_no_storage_leak(&body, &leaks);
            let (status, body, _) = send_json(
                state.clone(),
                person(&["visitors"]),
                &format!("/volumes/{volume}/presign"),
                serde_json::json!({"path": "x.txt", "method": "GET"}),
            )
            .await;
            assert_eq!(status, StatusCode::CONFLICT, "{volume} presign: {body}");
            assert_no_storage_leak(&body.to_string(), &leaks);
        }

        let (status, body, _) = send_request(
            state,
            person(&["visitors"]),
            "/volumes/ext-missing-creds/list",
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["code"], "credentials_unavailable");
        assert_no_storage_leak(
            &body,
            &[
                "no-creds-conn",
                "no-creds-bucket",
                "nc-prefix",
                s3_base.as_str(),
            ],
        );
    }

    #[tokio::test]
    async fn an_external_volume_and_its_presigned_link_work_without_the_managed_store() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("no-store", &external_test_creds());
        let (s3_base, _) = start_fake_s3().await;
        let kube = start_fake_api_with(external_connections(&s3_base)).await;
        let state = crate::router_tests::test_state_with_kube(kube);
        assert!(state.volume_store.is_none());

        let (status, body, _) = send_request(
            state.clone(),
            person(&["visitors"]),
            "/volumes/ext-volume/list",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        let (status, presign, _) = send_json(
            state.clone(),
            person(&["visitors"]),
            "/volumes/ext-volume/presign",
            serde_json::json!({"path": "report.csv", "method": "GET"}),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{presign}");
        let uri = presign["url"]
            .as_str()
            .unwrap()
            .strip_prefix("/api")
            .unwrap()
            .to_string();
        let (status, body, _) = send_public(state, "GET", &uri, Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&body));
        assert_eq!(body, b"id,value\n1,42\n");
    }

    #[tokio::test]
    async fn projected_credentials_are_read_only_for_plain_connection_names() {
        let _lock = KEYS_ENV_LOCK.lock().await;
        let _keys = keys_dir("partial", &[("complete", "AK", "SK")]);
        assert!(read_connection_s3_creds("complete").is_some());
        assert!(read_connection_s3_creds("missing").is_none());
        for bad in ["", "../complete", "a/b", "a\\b", "a..b"] {
            assert!(read_connection_s3_creds(bad).is_none(), "{bad}");
        }
        let partial = volume_keys_dir().join("partial");
        std::fs::create_dir_all(&partial).unwrap();
        std::fs::write(partial.join("accessKeyId"), "AK").unwrap();
        assert!(read_connection_s3_creds("partial").is_none());
    }
}
