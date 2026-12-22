//! The `StreamApp` API (D42): what runs on the streaming bus, and how it is doing.
//!
//! Slice 1 is read-only. Slice 3a adds the one verb a stream has — stop and resume by
//! patching `spec.stopped` (the checkpoint is kept, so `stopped: false` resumes from it).

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{
    Json, Router,
    extract::Path,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, patch as patch_route, post},
};
use kube::api::{Api, ApiResource, Patch, PatchParams};
use kube::core::ObjectMeta;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use utoipa::ToSchema;

use stardelt_crds::stream_app::{StreamApp as StreamAppKind, StreamAppSpec};

use crate::AppState;
use crate::api_json::ApiJson;
use crate::auth::Identity;
use crate::connection_routes::SignedIn;
use crate::error::Fail;
use crate::pipelines::{
    DIGEST_NOTE, DeploymentView, MANAGED_BY_LABEL, MANAGED_BY_NOVA, Provenance, ResourceError,
    answer, canonical, check_provenance, deployment_of_with, may_act, no_cluster, resource_fail,
    stamp_provenance, visible,
};

/// One `StreamApp`, as the Streams page needs it. No secret, no checkpoint path.
#[derive(Debug, Serialize, ToSchema)]
pub struct StreamView {
    pub namespace: String,
    pub name: String,
    pub owner_group: String,
    pub phase: String,
    /// The `Ready` condition's reason, when the operator set one (operator#322: `Restarting`).
    pub reason: Option<String>,
    pub last_error: Option<String>,
    /// How many times Spark has submitted the application (`status.attempts`); absent until
    /// the operator reports it (operator#336).
    pub attempts: Option<i64>,
    /// When Spark last submitted the application, RFC 3339 (`status.lastSubmittedAt`).
    pub last_submitted_at: Option<String>,
    pub stopped: bool,
    /// `spec.deletionPolicy`, defaulted: `Retain` keeps the source topic and its messages when
    /// this stream is deleted; `Delete` deletes the topic too (D18). Only a topic the operator
    /// created on the internal bus is affected.
    pub deletion_policy: String,
    pub source_connection: String,
    pub source_topic: String,
    pub sink_catalog: String,
    pub sink_table: String,
    pub sink_mode: String,
    pub run_as: Option<String>,
    /// The groups that may read the stream without being members (`spec.viewers`).
    pub viewers: Vec<String>,
    /// What a bundle deploy stamped on the stream: bundle, target, revision, repository,
    /// who and when. Absent when no bundle wrote it. `modified` is true when the spec was
    /// changed after the last deploy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deployment: Option<DeploymentView>,
}

#[derive(Serialize, ToSchema)]
pub struct StreamsResponse {
    /// Nova's own namespace: every stream lives here, and a write's path names it.
    pub namespace: String,
    pub streams: Vec<StreamView>,
}

/// The one verb a stream has: stop or resume by setting `spec.stopped`.
#[derive(Deserialize, ToSchema)]
pub struct StreamState {
    /// The desired `spec.stopped`.
    pub stopped: bool,
}

/// The body of a stream write (`nova#617` slice a). No credentials: `connectionRef` is the
/// name of a `Connection`, and Nova never stores or forwards a secret.
#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StreamWrite {
    /// The stream's name; the `PUT` path is authoritative and a different body name is refused.
    pub name: String,
    /// The group that owns the stream; the caller must be a member.
    pub owner_group: String,
    pub source: StreamSourceBody,
    pub sink: StreamSinkBody,
    /// `always` (default) or `on-failure`.
    #[serde(default)]
    pub restart_policy: Option<String>,
    /// Which bundle, target and commit this write deploys (`stardelt bundle deploy`).
    /// Omitted leaves what the stream already carries untouched.
    #[serde(default)]
    pub provenance: Option<Provenance>,
    /// Groups that may read this stream without being members (`spec.viewers`), read-only.
    /// At most 16, each a group name; empty writes none.
    #[serde(default)]
    pub viewers: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StreamSourceBody {
    /// Name of the `Connection` (`type: kafka`); absent means the platform's own bus.
    #[serde(default)]
    pub connection_ref: Option<String>,
    pub topic: String,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StreamSinkBody {
    pub catalog: String,
    /// `schema.table`.
    pub table: String,
    /// `merge` (default) or `append`.
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub merge_keys: Vec<String>,
    #[serde(default)]
    pub checkpoint_prefix: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StreamValidation {
    pub ok: bool,
    pub errors: Vec<StreamIssue>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StreamIssue {
    pub message: String,
}

/// The reason on the operator's `Ready` condition (`StreamAppStatus.conditions`).
fn ready_reason(status: &Value) -> Option<String> {
    status
        .get("conditions")?
        .as_array()?
        .iter()
        .find(|c| c.get("type").and_then(Value::as_str) == Some("Ready"))
        .and_then(|c| c.get("reason"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// One stream as the API answers it. No connection credentials and no checkpoint prefix.
pub fn stream_view(app: &Value, _who: &Identity) -> StreamView {
    let spec = app.get("spec").unwrap_or(app);
    let text = |v: Option<&Value>| v.and_then(Value::as_str).unwrap_or_default().to_string();
    let status = app.get("status").unwrap_or(&Value::Null);
    let phase = text(status.get("phase"));
    StreamView {
        namespace: text(app.pointer("/metadata/namespace")),
        name: text(app.pointer("/metadata/name")),
        owner_group: text(spec.get("ownerGroup")),
        phase: if phase.is_empty() {
            "Pending".to_string()
        } else {
            phase
        },
        reason: ready_reason(status),
        last_error: status
            .get("lastError")
            .and_then(Value::as_str)
            .map(str::to_string),
        attempts: status.get("attempts").and_then(Value::as_i64),
        last_submitted_at: status
            .get("lastSubmittedAt")
            .and_then(Value::as_str)
            .map(str::to_string),
        stopped: spec
            .get("stopped")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        deletion_policy: spec
            .get("deletionPolicy")
            .and_then(Value::as_str)
            .unwrap_or("Retain")
            .to_string(),
        source_connection: text(spec.pointer("/source/connectionRef")),
        source_topic: text(spec.pointer("/source/topic")),
        sink_catalog: text(spec.pointer("/sink/catalog")),
        sink_table: text(spec.pointer("/sink/table")),
        sink_mode: text(spec.pointer("/sink/mode")),
        run_as: spec
            .get("runAs")
            .and_then(Value::as_str)
            .map(str::to_string),
        viewers: crate::pipelines::viewers_of(spec),
        deployment: deployment_of_with(app, stream_spec_digest),
    }
}

/// The answer of `GET /api/streams`: the namespace and the caller's visible streams.
fn streams_response(namespace: &str, apps: &[Value], who: &Identity) -> StreamsResponse {
    StreamsResponse {
        namespace: namespace.to_string(),
        streams: visible_streams(apps, who),
    }
}

/// Every stream the caller may see, sorted by namespace then name. Pure: no cluster.
pub fn visible_streams(apps: &[Value], who: &Identity) -> Vec<StreamView> {
    let mut views: Vec<StreamView> = apps
        .iter()
        .filter_map(|app| {
            let spec = app.get("spec").unwrap_or(app);
            visible(who, spec).then(|| stream_view(app, who))
        })
        .collect();
    views.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    views
}

// ---------------------------------------------------------------------------
// The write rules (pure: no cluster)
// ---------------------------------------------------------------------------

/// What a write produces once every rule has passed.
#[derive(Debug)]
pub(crate) struct PlannedStream {
    group: String,
    spec: Value,
}

/// `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` with a length limit: a connection reference.
fn is_reference(value: &str) -> bool {
    let bytes = value.as_bytes();
    let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    !bytes.is_empty()
        && bytes.len() <= 63
        && plain(bytes[0])
        && plain(bytes[bytes.len() - 1])
        && bytes.iter().all(|b| plain(*b) || *b == b'-')
}

/// `^[a-z0-9][a-z0-9-]*$` with a length limit: a catalog name.
pub(crate) fn is_catalog(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// `[a-z0-9_]+`: one part of a `schema.table`.
fn is_table_part(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
}

fn bad_topic() -> String {
    "a stream needs a topic of 1 to 249 characters: letters, digits, dot, underscore or dash"
        .to_string()
}

fn bad_table() -> String {
    "sink.table is schema.table, lower-case letters, digits and underscores".to_string()
}

/// Every rule a stream write runs, in order, with the CRD's own limits
/// (`crates/stardelt-operator/src/crd.rs:1953-2072`). `Ok` carries the spec to write.
pub(crate) fn check_write(
    name: &str,
    body: &StreamWrite,
    who: &Identity,
) -> Result<PlannedStream, String> {
    // 1. The name the CRD (and the operator) accepts.
    crate::pipelines::validate_name(name)?;

    // 2. The path names the stream; a body may not rename it.
    if body.name != name {
        return Err("the body's name does not match the path".to_string());
    }

    // 3. One of the caller's own groups — an administrator writes for their groups too.
    if !who.groups.iter().any(|group| group == &body.owner_group) {
        return Err(format!(
            "you are not a member of the group {}",
            body.owner_group
        ));
    }

    // 3b. A bundle stamp, when the caller gives one: the same rules a pipeline's provenance
    // runs (`pipelines.rs::check_provenance`).
    if let Some(provenance) = &body.provenance {
        check_provenance(provenance)?;
    }

    // 4. The topic (the CRD's `^[A-Za-z0-9._-]{1,249}$`).
    let topic = &body.source.topic;
    if topic.is_empty()
        || topic.len() > 249
        || !topic
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return Err(bad_topic());
    }

    // 5. The connection reference, when one is named (a `Connection` name).
    if let Some(reference) = body.source.connection_ref.as_deref()
        && !is_reference(reference)
    {
        return Err(
            "source.connectionRef is a Connection name: 1 to 63 lower-case letters, digits and dashes"
                .to_string(),
        );
    }

    // 6. The catalog the sink table lives in.
    if !is_catalog(&body.sink.catalog) {
        return Err("sink.catalog is 1 to 63 lower-case letters, digits and dashes".to_string());
    }

    // 7. The sink table: `schema.table`, both parts lower-case, at most 128 characters.
    let table = &body.sink.table;
    match table.split_once('.') {
        Some((schema, rest))
            if is_table_part(schema) && is_table_part(rest) && table.len() <= 128 => {}
        _ => return Err(bad_table()),
    }

    // 8. The sink mode, `merge` when absent.
    let mode = body.sink.mode.as_deref().unwrap_or("merge");
    if mode != "merge" && mode != "append" {
        return Err("sink.mode is merge or append".to_string());
    }

    // 9. A merge sink needs 1 to 8 keys; an append sink names none.
    if mode == "merge" {
        if body.sink.merge_keys.is_empty() || body.sink.merge_keys.len() > 8 {
            return Err(
                "a merge sink needs 1 to 8 mergeKeys, each lower-case letters, digits and underscores"
                    .to_string(),
            );
        }
        if body
            .sink
            .merge_keys
            .iter()
            .any(|key| key.len() > 63 || !is_table_part(key))
        {
            return Err(
                "a merge key is 1 to 63 lower-case letters, digits and underscores".to_string(),
            );
        }
    } else if !body.sink.merge_keys.is_empty() {
        return Err("an append sink may not name mergeKeys".to_string());
    }

    // 10. The checkpoint prefix, when one is named.
    if let Some(prefix) = body.sink.checkpoint_prefix.as_deref() {
        let first = prefix.chars().next();
        if prefix.is_empty()
            || prefix.len() > 512
            || !first.is_some_and(|c| c.is_ascii_alphanumeric())
            || !prefix
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '/' | '-'))
        {
            return Err(
                "sink.checkpointPrefix is 1 to 512 characters: letters, digits, dot, underscore, slash or dash"
                    .to_string(),
            );
        }
    }

    // 11. The restart policy, `always` when absent.
    let restart = body.restart_policy.as_deref().unwrap_or("always");
    if restart != "always" && restart != "on-failure" {
        return Err("restartPolicy is always or on-failure".to_string());
    }

    // 12. The groups that may read it: the same rule a pipeline's viewers run.
    crate::pipelines::check_viewers(Some(&body.viewers))?;

    let mut source = json!({ "topic": body.source.topic });
    if let Some(reference) = &body.source.connection_ref {
        source["connectionRef"] = json!(reference);
    }
    let mut sink = json!({
        "catalog": body.sink.catalog,
        "table": body.sink.table,
        "mode": mode,
        "mergeKeys": body.sink.merge_keys,
    });
    if let Some(prefix) = &body.sink.checkpoint_prefix {
        sink["checkpointPrefix"] = json!(prefix);
    }
    let mut spec = json!({
        "ownerGroup": body.owner_group.clone(),
        "runAs": format!("pipeline-{}", body.owner_group),
        "source": source,
        "sink": sink,
        "restartPolicy": restart,
    });
    if !body.viewers.is_empty() {
        spec["viewers"] = json!(body.viewers);
    }
    Ok(PlannedStream {
        group: body.owner_group.clone(),
        // `runAs` is server-set: the stream runs as the group's principal (D42 decision 6).
        // `stopped` is never part of a write: it defaults to `false` on create and an update
        // leaves the stored value alone.
        spec,
    })
}

/// What a deploy decides about a stream: the fields a bundle target writes. Not `spec.stopped`
/// (stopping is not a change to the stream) and not `spec.ownerGroup` (it cannot change on PUT).
fn stream_spec_digest(resource: &Value) -> String {
    let spec = resource.get("spec").unwrap_or(resource);
    let decided = json!([
        spec.get("source"),
        spec.get("sink"),
        spec.get("engine"),
        spec.get("restartPolicy"),
        spec.get("viewers"),
    ]);
    Sha256::digest(canonical(&decided).as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Replace the pipeline digest `stamp_provenance` wrote with the stream's own: a `StreamApp` has
/// none of the pipeline fields that digest covers, so it would be a constant (nova#712).
fn stamp_stream_digest(resource: &mut Value) {
    let digest = stream_spec_digest(resource);
    resource["metadata"]["annotations"][DIGEST_NOTE] = json!(digest);
}

/// The `StreamApp` a create writes: Nova's labels, the group's principal, no client-supplied
/// metadata.
fn try_stream_resource(
    name: &str,
    planned: &PlannedStream,
    created_by: &str,
    provenance: Option<&Provenance>,
) -> Result<Value, String> {
    let spec: StreamAppSpec = serde_json::from_value(planned.spec.clone())
        .map_err(|e| format!("the stream spec is not a resource: {e}"))?;
    let labels = BTreeMap::from([
        (MANAGED_BY_LABEL.to_string(), MANAGED_BY_NOVA.to_string()),
        ("stardelt.io/owner-group".to_string(), planned.group.clone()),
    ]);
    let annotations =
        BTreeMap::from([("stardelt.io/created-by".to_string(), created_by.to_string())]);
    let mut resource = serde_json::to_value(StreamAppKind {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(crate::cluster::namespace()),
            labels: Some(labels),
            annotations: Some(annotations),
            ..Default::default()
        },
        spec,
        status: None,
    })
    .map_err(|e| format!("the stream resource did not serialise: {e}"))?;
    if let Some(serialized) = resource.get_mut("spec") {
        crate::pipelines::keep_shape(serialized, &planned.spec);
    }
    if let Some(provenance) = provenance {
        stamp_provenance(&mut resource, provenance, created_by);
        stamp_stream_digest(&mut resource);
    }
    Ok(resource)
}

#[cfg(test)]
fn stream_resource(
    name: &str,
    planned: &PlannedStream,
    created_by: &str,
    provenance: Option<&Provenance>,
) -> Value {
    try_stream_resource(name, planned, created_by, provenance).expect("a stream spec deserialises")
}

/// The `StreamApp` resources of Nova's namespace. `None` without a cluster connection.
fn stream_api(state: &AppState) -> Result<Api<kube::api::DynamicObject>, Fail> {
    let Some(client) = state.kube.clone() else {
        return Err(no_cluster());
    };
    Ok(Api::namespaced_with(
        client,
        &crate::cluster::namespace(),
        &ApiResource::erase::<StreamAppKind>(&()),
    ))
}

/// Delete one `StreamApp` of Nova's namespace. A resource that is already gone is success.
pub(crate) async fn delete_stream(state: &AppState, name: &str) -> Result<(), Fail> {
    let api = stream_api(state)?;
    match api.delete(name, &kube::api::DeleteParams::default()).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(er)) if er.code == 404 => Ok(()),
        Err(e) => Err(resource_fail(ResourceError::Unavailable(e.to_string()))),
    }
}

/// Every `StreamApp` of Nova's namespace.
pub(crate) async fn stream_apps(state: &AppState) -> Result<Vec<Value>, Fail> {
    let api = stream_api(state)?;
    let objects = api
        .list(&kube::api::ListParams::default())
        .await
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    objects
        .items
        .into_iter()
        .map(|o| {
            serde_json::to_value(o)
                .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))
        })
        .collect()
}

fn not_found() -> Fail {
    // Indistinguishable from a stream that does not exist (and from one the caller may not see).
    Fail::new(axum::http::StatusCode::NOT_FOUND, "not found")
}

#[utoipa::path(
    get,
    operation_id = "streams_list",
    path = "/api/streams",
    tag = "public",
    description = "The calling user's streams: every `StreamApp` of their groups, and all of them for an administrator. `phase` is the operator's `status.phase` (`Pending` when it has not reported yet); `lastError` is the application's own terminal message when the phase is `Failed`; `stopped` is `spec.stopped`. `deletionPolicy` is `Retain` or `Delete`: `Retain` keeps the source topic and its messages when the stream is deleted. `attempts` is how many times Spark has submitted the application and `lastSubmittedAt` when it last did; both are absent until the operator reports them. `namespace` is Nova's own namespace; every stream lives there, and it is the `<namespace>` segment a write's path takes. No connection credentials and no checkpoint prefix are part of an answer. Answers `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The caller's streams, sorted by namespace and name", body = StreamsResponse),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(signed: SignedIn) -> Response {
    let result = match stream_apps(signed.state()).await {
        Ok(apps) => Ok(streams_response(
            &crate::cluster::namespace(),
            &apps,
            signed.identity(),
        )),
        Err(fail) => Err(fail),
    };
    answer(result)
}

/// Stop or resume one stream: merge `spec.stopped` and answer the updated view.
#[utoipa::path(
    patch,
    operation_id = "streams_patch",
    path = "/api/streams/{namespace}/{name}",
    tag = "public",
    description = "Stop or resume one stream by setting `spec.stopped` (the one verb a stream has). `true` stops the job and keeps the checkpoint so `false` resumes from it. A stream the caller may not see, a foreign namespace, and a name that does not exist all answer the same `404`. The answer is the updated stream view. Answers `Cache-Control: no-store`.",
    params(
        ("namespace" = String, Path, description = "The stream's namespace; only Nova's own namespace"),
        ("name" = String, Path, description = "The stream's name"),
    ),
    request_body = StreamState,
    responses(
        (status = 200, description = "The stream, with `spec.stopped` applied", body = StreamView),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such stream, or the caller may not see it, or the namespace is not Nova's own", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn patch(
    signed: SignedIn,
    Path((namespace, name)): Path<(String, String)>,
    Json(body): Json<StreamState>,
) -> Response {
    answer(
        patch_stream(
            signed.state(),
            signed.identity(),
            &namespace,
            &name,
            body.stopped,
        )
        .await,
    )
}

async fn patch_stream(
    state: &AppState,
    who: &Identity,
    namespace: &str,
    name: &str,
    stopped: bool,
) -> Result<StreamView, Fail> {
    if namespace != crate::cluster::namespace() {
        return Err(not_found());
    }
    let api = stream_api(state)?;
    let app = api.get(name).await.map_err(|e| match e {
        kube::Error::Api(er) if er.code == 404 => not_found(),
        other => resource_fail(ResourceError::Unavailable(other.to_string())),
    })?;
    let app_value = serde_json::to_value(&app)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    let spec = app_value.get("spec").unwrap_or(&app_value);
    if !may_act(who, spec) {
        return Err(not_found());
    }
    let patched = api
        .patch(
            name,
            &PatchParams::default(),
            &Patch::Merge(json!({"spec": {"stopped": stopped}})),
        )
        .await
        .map_err(|e| match e {
            kube::Error::Api(er) if er.code == 404 => not_found(),
            other => resource_fail(ResourceError::Unavailable(other.to_string())),
        })?;
    let patched = serde_json::to_value(patched)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    Ok(stream_view(&patched, who))
}

/// Remove one `StreamApp`. A stream that is already gone is success: a `404` from the
/// API server is not an error (the same rule as `PipelineResources::delete`).
async fn remove_stream(
    state: &AppState,
    who: &Identity,
    namespace: &str,
    name: &str,
) -> Result<(), Fail> {
    if namespace != crate::cluster::namespace() {
        return Err(not_found());
    }
    let api = stream_api(state)?;
    let app = match api.get(name).await {
        Ok(app) => app,
        // Already gone is success: a `404` is not an error (the same rule as
        // `PipelineResources::delete`); there is no ownership left to check.
        Err(kube::Error::Api(er)) if er.code == 404 => return Ok(()),
        Err(other) => return Err(resource_fail(ResourceError::Unavailable(other.to_string()))),
    };
    let app_value = serde_json::to_value(&app)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    let spec = app_value.get("spec").unwrap_or(&app_value);
    if !may_act(who, spec) {
        return Err(not_found());
    }
    match api.delete(name, &kube::api::DeleteParams::default()).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(er)) if er.code == 404 => Ok(()),
        Err(other) => Err(resource_fail(ResourceError::Unavailable(other.to_string()))),
    }
}

/// The principal check: `Ok(Ok(()))` when the group's `ServicePrincipal` is ready,
/// `Ok(Err(sentence))` when it is not, `Err` when the cluster did not answer.
async fn principal_ready(state: &AppState, group: &str) -> Result<Result<(), String>, Fail> {
    let Some(client) = state.kube.clone() else {
        return Err(no_cluster());
    };
    let principals = crate::pipelines::PipelineResources::cluster(client)
        .principals()
        .await
        .map_err(resource_fail)?;
    let view = crate::pipelines::principal_view(&principals, group);
    if view.ready {
        Ok(Ok(()))
    } else {
        Ok(Err(view.message.unwrap_or_default()))
    }
}

fn refused(message: String) -> StreamValidation {
    StreamValidation {
        ok: false,
        errors: vec![StreamIssue { message }],
    }
}

/// The sink pre-flight, read-only: the caller's groups must hold a write grant on the sink
/// catalog, and the sink table must exist as the caller — one `SELECT 1 … LIMIT 0` through
/// Trino. Nothing is written. `Ok(Err(sentence))` is a refusal a route answers as a sentence;
/// `Err` is the engine not answering, which keeps the route's cluster-error behaviour.
async fn sink_preflight(
    state: &AppState,
    who: &Identity,
    access: Option<crate::auth::Secret>,
    sink: &StreamSinkBody,
) -> Result<Result<(), String>, Fail> {
    if !crate::catalog::identity_can_write_catalog(state, who, &sink.catalog).await {
        return Ok(Err(format!(
            "your groups have no write grant on catalog `{}` — the sink table `{}` lives there; ask the catalog owner for a write grant",
            sink.catalog, sink.table
        )));
    }
    // `check_write` refuses a table that is not `schema.table`, so the split names two parts.
    let Some((schema, table)) = sink.table.split_once('.') else {
        return Ok(Err(bad_table()));
    };
    let principal = crate::auth::Principal {
        identity: who.clone(),
        via: "session",
        access_token: access,
        client_id: None,
    };
    let sql = format!(
        "SELECT 1 FROM \"{}\".\"{}\".\"{}\" LIMIT 0",
        sink.catalog, schema, table
    );
    match crate::trino::execute_from(state, sql, Some(&principal), "nova-stream-preflight").await {
        Ok(_) => Ok(Ok(())),
        Err(message) => {
            let status = crate::trino::error_status(&message);
            if status != StatusCode::BAD_REQUEST {
                // The engine did not run the statement (502): the route's cluster error, never
                // a sentence about the sink.
                return Err(Fail::new(status, message));
            }
            Ok(Err(format!(
                "the sink table `{}` does not exist in catalog `{}` — create it first; the stream writes into it",
                sink.table, sink.catalog
            )))
        }
    }
}

/// Check a write without writing it: every rule, then the group's principal, then the sink.
async fn validate_stream(
    state: &AppState,
    who: &Identity,
    access: Option<crate::auth::Secret>,
    body: StreamWrite,
) -> Result<StreamValidation, Fail> {
    if let Err(message) = check_write(&body.name, &body, who) {
        return Ok(refused(message));
    }
    match principal_ready(state, &body.owner_group).await? {
        Ok(()) => {}
        Err(message) => return Ok(refused(message)),
    }
    match sink_preflight(state, who, access, &body.sink).await? {
        Ok(()) => Ok(StreamValidation {
            ok: true,
            errors: Vec::new(),
        }),
        Err(message) => Ok(refused(message)),
    }
}

fn to_value(app: kube::api::DynamicObject) -> Result<Value, Fail> {
    serde_json::to_value(app).map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))
}

fn unavailable(error: kube::Error) -> Fail {
    resource_fail(ResourceError::Unavailable(error.to_string()))
}

/// The rules an update of a stored stream must pass before anything is merged: the caller may
/// act on it (the read path's rule and its 404), Nova wrote it, and its group does not change.
/// `group` is the body's `ownerGroup`.
fn check_existing(who: &Identity, existing: &Value, group: &str) -> Result<(), Fail> {
    let spec = existing.get("spec").unwrap_or(existing);
    if !may_act(who, spec) {
        return Err(not_found());
    }
    ensure_nova_managed(existing)?;
    if spec.get("ownerGroup").and_then(Value::as_str) != Some(group) {
        return Err(Fail::new(
            StatusCode::BAD_REQUEST,
            "the group of an existing stream cannot change",
        ));
    }
    Ok(())
}

/// A stream Nova did not write is not changed here: it belongs to whoever wrote it.
fn ensure_nova_managed(app: &Value) -> Result<(), Fail> {
    if crate::pipelines::nova_managed(app) {
        Ok(())
    } else {
        Err(Fail::new(
            StatusCode::CONFLICT,
            "this stream was created outside Nova; change it where it was created",
        ))
    }
}

/// The update path: merge the planned spec and Nova's labels into the stored object, answer the
/// written object's view.
async fn update_stream(
    api: &Api<kube::api::DynamicObject>,
    name: &str,
    planned: &PlannedStream,
    who: &Identity,
    existing: &Value,
    provenance: Option<&Provenance>,
) -> Result<StreamView, Fail> {
    let mut merged = existing.clone();
    merged["spec"] = planned.spec.clone();
    if let Some(provenance) = provenance {
        stamp_provenance(&mut merged, provenance, &who.display_name);
        stamp_stream_digest(&mut merged);
    }
    let patched = api
        .patch(
            name,
            &PatchParams::default(),
            &Patch::Merge(json!({
                "metadata": {
                    "labels": merged.pointer("/metadata/labels").cloned().unwrap_or(Value::Null),
                    "annotations": merged.pointer("/metadata/annotations").cloned().unwrap_or(Value::Null),
                },
                "spec": planned.spec,
            })),
        )
        .await
        .map_err(|e| match e {
            kube::Error::Api(er) if er.code == 404 => not_found(),
            kube::Error::Api(er) if er.code == 409 => Fail::new(
                StatusCode::CONFLICT,
                "the stream changed while it was being written; retry",
            ),
            other => unavailable(other),
        })?;
    Ok(stream_view(&to_value(patched)?, who))
}

/// Create or update one stream: the body is the whole editable state, `spec.stopped` is left
/// alone, and the answer is the stored object's view.
pub(crate) async fn put_stream(
    state: &AppState,
    who: &Identity,
    access: Option<crate::auth::Secret>,
    namespace: &str,
    name: &str,
    body: StreamWrite,
) -> Result<StreamView, Fail> {
    if namespace != crate::cluster::namespace() {
        return Err(not_found());
    }
    let planned = check_write(name, &body, who)
        .map_err(|message| Fail::new(StatusCode::BAD_REQUEST, message))?;

    let api = stream_api(state)?;

    let existing = match api.get(name).await {
        Ok(app) => Some(to_value(app)?),
        Err(kube::Error::Api(er)) if er.code == 404 => None,
        Err(other) => return Err(unavailable(other)),
    };
    if let Some(existing) = &existing {
        check_existing(who, existing, &body.owner_group)?;
    }

    match principal_ready(state, &body.owner_group).await? {
        Ok(()) => {}
        Err(message) => return Err(Fail::new(StatusCode::CONFLICT, message)),
    }
    // The sink pre-flight: the same read-only checks `streams_validate` runs, after the rules
    // and the principal, before anything is written.
    match sink_preflight(state, who, access, &body.sink).await? {
        Ok(()) => {}
        Err(message) => return Err(Fail::new(StatusCode::BAD_REQUEST, message)),
    }
    if let Some(existing) = &existing {
        return update_stream(
            &api,
            name,
            &planned,
            who,
            existing,
            body.provenance.as_ref(),
        )
        .await;
    }

    let resource = try_stream_resource(name, &planned, &who.display_name, body.provenance.as_ref())
        .map_err(|message| Fail::new(StatusCode::INTERNAL_SERVER_ERROR, message))?;
    let object: kube::api::DynamicObject = serde_json::from_value(resource)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    match api.create(&kube::api::PostParams::default(), &object).await {
        Ok(created) => Ok(stream_view(&to_value(created)?, who)),
        // Another writer won the race between the read and the create: take the update path once.
        Err(kube::Error::Api(er)) if er.code == 409 => {
            let existing = api.get(name).await.map_err(|e| match e {
                kube::Error::Api(er) if er.code == 404 => not_found(),
                other => unavailable(other),
            })?;
            let existing = to_value(existing)?;
            check_existing(who, &existing, &body.owner_group)?;
            update_stream(
                &api,
                name,
                &planned,
                who,
                &existing,
                body.provenance.as_ref(),
            )
            .await
        }
        Err(other) => Err(unavailable(other)),
    }
}

/// Replay one stored `StreamApp` document, as `who`: the stream half of
/// `POST /api/deployments/{id}/rollback`. Every rule is the write's own (`put_stream`); the
/// answer says whether a stream was created or updated, so the replay's row can name it.
pub(crate) async fn apply_stream_document(
    state: &AppState,
    who: &Identity,
    access: Option<crate::auth::Secret>,
    document: &Value,
) -> Result<&'static str, Fail> {
    let body: StreamWrite = serde_json::from_value(document.clone()).map_err(|e| {
        Fail::new(
            StatusCode::BAD_REQUEST,
            format!("the recorded document no longer fits a stream: {e}"),
        )
    })?;
    let api = stream_api(state)?;
    let existed = match api.get(&body.name).await {
        Ok(_) => true,
        Err(kube::Error::Api(er)) if er.code == 404 => false,
        Err(other) => return Err(unavailable(other)),
    };
    // `put_stream` takes the body by value, so the name is cloned first (the pattern at
    // `pipelines.rs:6000`): `&body.name` and a moved `body` in one call is E0505.
    let name = body.name.clone();
    put_stream(
        state,
        who,
        access,
        &crate::cluster::namespace(),
        &name,
        body,
    )
    .await?;
    Ok(if existed { "updated" } else { "created" })
}

#[utoipa::path(
    post,
    operation_id = "streams_validate",
    path = "/api/streams/validate",
    tag = "public",
    description = "Check a stream write without writing it. The body is the body of `streams_put`: the stream's `name`, the `ownerGroup` the caller must belong to, `source` (`topic`, optional `connectionRef` naming a `Connection`) and `sink` (`catalog`, `table` as `schema.table`, `mode` `merge` or `append`, `mergeKeys`, optional `checkpointPrefix`), plus an optional `restartPolicy` (`always` or `on-failure`) and an optional `provenance` (`bundle`, `target`, optional `revision` and `repository`). Every rule a write runs is checked in order — the name, the body's name against the path's, the caller's groups, the provenance, the topic, the connection reference, the catalog, the table, the mode, the merge keys, the checkpoint prefix, the restart policy — and then the group's ready `ServicePrincipal`, then the sink pre-flight: a catalog the caller's groups may not write is a sentence with the catalog's name, and a sink table that does not exist is a sentence naming catalog and table (read-only checks; nothing is written). `provenance` is the stamp a bundle deploy writes; it is checked with the same rules as a pipeline's, and the answer's `deployment` is what is stored. A rule that refuses is an answer, `ok: false` with one sentence in `errors`, status 200, never a 4xx; nothing is written. A cluster that does not answer is still 502 or 503, as on `pipelines_validate`. Answers `Cache-Control: no-store`.",
    request_body = StreamWrite,
    responses(
        (status = 200, description = "The verdict: accepted, or the one sentence that refuses it", body = StreamValidation),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn validate(signed: SignedIn, ApiJson(body): ApiJson<StreamWrite>) -> Response {
    answer(
        validate_stream(
            signed.state(),
            signed.identity(),
            signed.access().ok().cloned(),
            body,
        )
        .await,
    )
}

#[utoipa::path(
    put,
    operation_id = "streams_put",
    path = "/api/streams/{namespace}/{name}",
    tag = "public",
    description = "Create or update one stream (`StreamApp`, D42). The body is the body of `streams_validate`; `name` must be the path's name. `provenance` (`bundle`, `target`, optional `revision` and `repository`) is the stamp a bundle deploy writes; it is checked with the same rules as a pipeline's, and the answer's `deployment` is what is stored. Nova writes `runAs: pipeline-<groupId>` itself (never from the body), stamps its own labels and the creator's annotation, and never carries `stopped`: it defaults to `false` on create and an update leaves the stored value alone. Refusals, in this order: a name outside 1 to 40 lower-case letters, digits and dashes starting with a letter, a body name that differs from the path, a group the caller is not a member of, a topic outside 1 to 249 letters, digits, dot, underscore or dash, a bad connection reference, catalog, table, mode, merge key, checkpoint prefix or restart policy, a bundle stamp outside a pipeline's provenance rules — all 400; a group without a ready `ServicePrincipal` 409 with the `principals` route's message; then the sink pre-flight: a catalog the caller's groups may not write, or a sink table that does not exist, 400 with a sentence naming the catalog, or the catalog and the table; a stream that belongs to another group 404 (the read path's rule, like a stream that does not exist); a body that moves an existing stream to another group 400 \"the group of an existing stream cannot change\"; a stream Nova did not write 409 `this stream was created outside Nova; change it where it was created`; a stream another writer changed between the read and the write 409 `the stream changed while it was being written; retry`. A foreign namespace and a stream that vanished are 404. The answer is the stored stream's view. Answers `Cache-Control: no-store`.",
    params(
        ("namespace" = String, Path, description = "The stream's namespace; only Nova's own namespace"),
        ("name" = String, Path, description = "The stream's name"),
    ),
    request_body = StreamWrite,
    responses(
        (status = 200, description = "The stream as written", body = StreamView),
        (status = 400, description = "A rule of the body refuses the write, with its sentence", body = crate::openapi::ErrorResponse),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 404, description = "The namespace is not Nova's own", body = crate::openapi::ErrorResponse),
        (status = 409, description = "No ready principal, a stream written outside Nova, or a concurrent change", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn put(
    signed: SignedIn,
    Path((namespace, name)): Path<(String, String)>,
    ApiJson(body): ApiJson<StreamWrite>,
) -> Response {
    answer(
        put_stream(
            signed.state(),
            signed.identity(),
            signed.access().ok().cloned(),
            &namespace,
            &name,
            body,
        )
        .await,
    )
}

#[utoipa::path(
    delete,
    operation_id = "streams_delete",
    path = "/api/streams/{namespace}/{name}",
    tag = "public",
    description = "Delete one StreamApp that the caller's group owns. A `KafkaTopic` the operator created for the stream (platform bus, no `connectionRef`) follows `spec.deletionPolicy`: with `Delete` the topic is owned by the `StreamApp`, so Kubernetes deletes it and the topic operator deletes the topic with every message in it; with `Retain` (the default) the `KafkaTopic` carries no owner reference and stays, with every message, still managed. A topic read through a `Connection`, or one another `KafkaTopic` manages, always stays. Answers 204 when the object is gone, including when it was already gone.",
    params(
        ("namespace" = String, Path, description = "Namespace (must be the platform namespace)"),
        ("name" = String, Path, description = "StreamApp name"),
    ),
    responses(
        (status = 204, description = "The StreamApp is gone"),
        (status = 404, description = "No such stream, another namespace, or the caller may not act on it", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No cluster connection", body = crate::openapi::ErrorResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn remove(
    signed: SignedIn,
    Path((namespace, name)): Path<(String, String)>,
) -> Response {
    match remove_stream(signed.state(), signed.identity(), &namespace, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(fail) => fail.into_response(),
    }
}

/// The stream routes, uncacheable like the pipelines ones.
pub(crate) fn router() -> Router<Arc<AppState>> {
    Router::new()
        .route("/streams", get(list))
        .route("/streams/validate", post(validate))
        .route(
            "/streams/{namespace}/{name}",
            patch_route(patch).put(put).delete(remove),
        )
        .route_layer(axum::middleware::from_fn(crate::pipelines::no_store))
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use serde_json::{Value, json};

    use super::{
        StreamSinkBody, StreamSourceBody, StreamWrite, apply_stream_document, check_write,
        patch_stream, put_stream, remove_stream, stream_resource, stream_spec_digest, stream_view,
        streams_response, validate_stream, visible_streams,
    };
    use crate::auth::Identity;
    use crate::pipelines::{Provenance, deployment_of};

    fn who(sub: &str, groups: &[&str], admin: bool) -> Identity {
        Identity {
            sub: sub.into(),
            display_name: sub.into(),
            email: None,
            name: None,
            groups: groups.iter().map(|g| g.to_string()).collect(),
            roles: vec![],
            groups_overage: false,
            is_admin: admin,
        }
    }

    fn app(name: &str, group: &str) -> Value {
        json!({
            "metadata": {
                "name": name,
                "namespace": crate::cluster::namespace(),
                "labels": {
                    "app.kubernetes.io/managed-by": "stardelt-nova",
                    "stardelt.io/owner-group": group,
                }
            },
            "spec": {
                "ownerGroup": group,
                "runAs": format!("pipeline-{group}"),
                "source": {"connectionRef": "pegelonline", "topic": "pegelonline.measurements"},
                "sink": {"catalog": "shared", "table": "silver.pegelonline_measurements", "mode": "merge"}
            },
            "status": {"phase": "Running", "lastError": null}
        })
    }

    #[test]
    fn the_answer_names_the_namespace_where_every_stream_lives() {
        let answer = streams_response(
            "stardelt",
            &[app("demo", "sales")],
            &who("u", &["sales"], false),
        );
        assert_eq!(answer.namespace, "stardelt");
        assert_eq!(answer.streams.len(), 1);
        assert_eq!(answer.streams[0].namespace, "stardelt");
    }

    #[test]
    fn a_member_sees_only_their_groups_streams() {
        let apps = vec![app("a", "sales"), app("b", "marketing")];
        let views = visible_streams(&apps, &who("u", &["sales"], false));
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].name, "a");
        assert_eq!(views[0].owner_group, "sales");
    }

    #[test]
    fn an_administrator_sees_every_stream() {
        let apps = vec![app("a", "sales"), app("b", "marketing")];
        let views = visible_streams(&apps, &who("admin", &["stardelt-admins"], true));
        assert_eq!(views.len(), 2);
        assert_eq!(views[0].name, "a");
        assert_eq!(views[1].name, "b");
    }

    #[test]
    fn visible_streams_shows_a_stream_to_its_viewers() {
        let mut shared = app("shared", "sales");
        shared["spec"]["viewers"] = json!(["visitors"]);
        let apps = [shared];
        let viewer = visible_streams(&apps, &who("demo", &["visitors"], false));
        assert_eq!(viewer.len(), 1, "a viewer sees the stream it was named on");
        assert_eq!(viewer[0].name, "shared");
        assert!(
            visible_streams(&apps, &who("other", &["analytics"], false)).is_empty(),
            "another group does not"
        );
        assert_eq!(
            visible_streams(&apps, &who("root", &[], true)).len(),
            1,
            "an administrator sees it either way"
        );
    }

    #[test]
    fn a_stream_without_status_is_pending_and_has_no_error() {
        let mut no_status = app("fresh", "sales");
        no_status.as_object_mut().unwrap().remove("status");
        let views = visible_streams(&[no_status], &who("u", &["sales"], false));
        assert_eq!(views.len(), 1);
        assert_eq!(views[0].phase, "Pending");
        assert!(views[0].last_error.is_none());
        assert!(!views[0].stopped);
        assert!(views[0].reason.is_none());
        assert!(views[0].attempts.is_none());
        assert!(views[0].last_submitted_at.is_none());
    }

    #[test]
    fn a_restarting_stream_carries_the_ready_reason() {
        let mut restarting = app("loops", "sales");
        restarting["status"] = json!({
            "phase": "Running",
            "lastError": "container exited with code 1",
            "conditions": [
                {"type": "Ready", "status": "True", "reason": "Restarting"}
            ]
        });
        let view = stream_view(&restarting, &who("u", &["sales"], false));
        assert_eq!(view.phase, "Running");
        assert_eq!(view.reason.as_deref(), Some("Restarting"));
        assert_eq!(
            view.last_error.as_deref(),
            Some("container exited with code 1")
        );
    }

    #[test]
    fn a_restarted_stream_carries_its_attempt_count() {
        let mut looped = app("loops", "sales");
        looped["status"] = json!({
            "phase": "Running",
            "attempts": 25,
            "lastSubmittedAt": "2026-11-08T04:57:34Z"
        });
        let view = stream_view(&looped, &who("u", &["sales"], false));
        assert_eq!(view.attempts, Some(25));
        assert_eq!(
            view.last_submitted_at.as_deref(),
            Some("2026-11-08T04:57:34Z")
        );
    }

    #[test]
    fn a_foreign_namespace_is_not_found() {
        let caller = who("u", &["sales"], false);
        let ns = crate::cluster::namespace();
        let view = stream_view(&app("a", "sales"), &caller);
        assert_eq!(view.namespace, ns);
        // The namespace guard is enforced by patch_stream; the pure mapping stays small.
    }

    /// A write body that every rule accepts, so a test can break exactly one field.
    fn body_named(name: &str) -> StreamWrite {
        StreamWrite {
            name: name.to_string(),
            owner_group: "sales".to_string(),
            source: StreamSourceBody {
                connection_ref: Some("pegelonline".to_string()),
                topic: "pegelonline.measurements".to_string(),
            },
            sink: StreamSinkBody {
                catalog: "shared".to_string(),
                table: "silver.pegelonline_measurements".to_string(),
                mode: None,
                merge_keys: vec!["station_id".to_string()],
                checkpoint_prefix: None,
            },
            restart_policy: None,
            provenance: None,
            viewers: Vec::new(),
        }
    }

    #[test]
    fn a_write_needs_a_group_the_caller_is_in() {
        let error = check_write(
            "pegelonline-live",
            &body_named("pegelonline-live"),
            &who("u", &["marketing"], false),
        )
        .expect_err("a group the caller is not in is refused");
        assert_eq!(error, "you are not a member of the group sales");
    }

    #[test]
    fn the_body_name_must_match_the_path() {
        let error = check_write("a", &body_named("b"), &who("u", &["sales"], false))
            .expect_err("the body may not rename the stream");
        assert_eq!(error, "the body's name does not match the path");
    }

    #[test]
    fn a_merge_sink_needs_one_to_eight_merge_keys() {
        let caller = who("u", &["sales"], false);
        let mut none = body_named("a");
        none.sink.merge_keys = vec![];
        let error = check_write("a", &none, &caller).expect_err("no key is refused");
        assert!(error.contains("1 to 8 mergeKeys"), "{error}");

        let mut nine = body_named("a");
        nine.sink.merge_keys = (0..9).map(|i| format!("key_{i}")).collect();
        let error = check_write("a", &nine, &caller).expect_err("nine keys are refused");
        assert!(error.contains("1 to 8 mergeKeys"), "{error}");

        let mut two = body_named("a");
        two.sink.merge_keys = vec!["station_id".to_string(), "observed_at".to_string()];
        let planned = check_write("a", &two, &caller).expect("two keys are accepted");
        assert_eq!(
            planned.spec.pointer("/sink/mergeKeys"),
            Some(&json!(["station_id", "observed_at"]))
        );
    }

    #[test]
    fn an_append_sink_may_not_name_merge_keys() {
        let mut append = body_named("a");
        append.sink.mode = Some("append".to_string());
        let error = check_write("a", &append, &who("u", &["sales"], false))
            .expect_err("an append sink with a key is refused");
        assert_eq!(error, "an append sink may not name mergeKeys");

        append.sink.merge_keys = vec![];
        let planned = check_write("a", &append, &who("u", &["sales"], false))
            .expect("an append sink without keys is accepted");
        assert_eq!(
            planned.spec.pointer("/sink/mode"),
            Some(&json!("append")),
            "the body's mode is written"
        );
        let resource = stream_resource("a", &planned, "alice", None);
        assert_eq!(
            resource["spec"], planned.spec,
            "the typed StreamApp keeps the append sink's empty mergeKeys and every other key"
        );
        assert_eq!(
            resource.pointer("/spec/sink/mergeKeys"),
            Some(&json!([])),
            "an append sink still writes mergeKeys: []"
        );
    }

    #[test]
    fn a_write_carries_the_viewers_it_is_given() {
        let caller = who("u", &["sales"], false);
        let mut body = body_named("a");
        body.viewers = vec!["visitors".to_string(), "analytics".to_string()];
        let planned = check_write("a", &body, &caller).expect("two groups are accepted");
        assert_eq!(
            planned.spec.get("viewers"),
            Some(&json!(["visitors", "analytics"]))
        );
        let mut none = body_named("b");
        none.viewers = Vec::new();
        let planned = check_write("b", &none, &caller).expect("no viewers is accepted");
        assert!(
            planned.spec.get("viewers").is_none(),
            "an empty list writes no key"
        );
    }

    #[test]
    fn a_write_refuses_more_than_sixteen_viewers() {
        let caller = who("u", &["sales"], false);
        let mut body = body_named("a");
        body.viewers = (0..17).map(|i| format!("group{i}")).collect();
        let error = check_write("a", &body, &caller).expect_err("seventeen is refused");
        assert_eq!(error, "viewers holds at most 16 groups");
    }

    #[test]
    fn a_write_refuses_a_viewer_that_is_not_a_group() {
        let caller = who("u", &["sales"], false);
        let mut body = body_named("a");
        body.viewers = vec!["not a group".to_string()];
        let error = check_write("a", &body, &caller).expect_err("a bad group is refused");
        assert!(error.contains("which is not a group name"), "{error}");
    }

    #[test]
    fn a_stream_view_answers_its_viewers_and_a_changed_list_is_drift() {
        let caller = who("u", &["sales"], false);
        let mut app = app("a", "sales");
        app["spec"]["viewers"] = json!(["visitors"]);
        let view = stream_view(&app, &caller);
        assert_eq!(view.viewers, vec!["visitors".to_string()]);
        let before = stream_spec_digest(&app);
        app["spec"]["viewers"] = json!(["analytics"]);
        assert_ne!(
            before,
            stream_spec_digest(&app),
            "the viewers are part of the spec digest"
        );
    }

    #[test]
    fn a_stream_view_carries_the_deletion_policy_and_defaults_to_retain() {
        let caller = who("u", &["sales"], false);
        let mut app = app("a", "sales");
        assert_eq!(
            stream_view(&app, &caller).deletion_policy,
            "Retain",
            "a stream without the field keeps its source topic (D18)"
        );
        app["spec"]["deletionPolicy"] = json!("Delete");
        assert_eq!(stream_view(&app, &caller).deletion_policy, "Delete");
    }

    #[test]
    fn a_bad_topic_and_a_bad_table_are_refused() {
        let caller = who("u", &["sales"], false);
        let mut topic = body_named("a");
        topic.source.topic = "bad topic!".to_string();
        let error = check_write("a", &topic, &caller).expect_err("a bad topic is refused");
        assert_eq!(
            error,
            "a stream needs a topic of 1 to 249 characters: letters, digits, dot, underscore or dash"
        );

        let mut table = body_named("a");
        table.sink.table = "silver".to_string();
        let error =
            check_write("a", &table, &caller).expect_err("a table without a dot is refused");
        assert_eq!(
            error,
            "sink.table is schema.table, lower-case letters, digits and underscores"
        );
    }

    #[test]
    fn the_resource_carries_nova_labels_and_the_group_principal() {
        let planned = check_write("a", &body_named("a"), &who("u", &["sales"], false))
            .expect("the body is accepted");
        let resource = stream_resource("a", &planned, "Ada Lovelace", None);
        assert_eq!(
            resource.pointer("/spec/runAs"),
            Some(&json!("pipeline-sales"))
        );
        assert_eq!(
            resource.pointer("/metadata/labels/app.kubernetes.io~1managed-by"),
            Some(&json!("stardelt-nova"))
        );
        assert_eq!(
            resource.pointer("/metadata/labels/stardelt.io~1owner-group"),
            Some(&json!("sales"))
        );
        assert_eq!(
            resource.pointer("/metadata/annotations/stardelt.io~1created-by"),
            Some(&json!("Ada Lovelace"))
        );
        assert_eq!(resource.pointer("/spec/stopped"), None, "no `stopped`");
        assert_eq!(resource["kind"], json!("StreamApp"));
    }

    /// A bundle stamp that every provenance rule accepts.
    fn provenance(bundle: &str, target: &str) -> Provenance {
        Provenance {
            bundle: bundle.to_string(),
            target: target.to_string(),
            revision: None,
            repository: None,
            preview: None,
            expires_at: None,
        }
    }

    #[test]
    fn a_write_accepts_a_valid_bundle_stamp() {
        let mut body = body_named("a");
        body.provenance = Some(provenance("taxi", "prod"));
        let planned = check_write("a", &body, &who("u", &["sales"], false))
            .expect("a plain bundle stamp is accepted");
        assert_eq!(
            planned.spec.pointer("/ownerGroup"),
            Some(&json!("sales")),
            "the stamp does not change the spec"
        );
    }

    #[test]
    fn a_write_refuses_a_bad_bundle_name() {
        let mut body = body_named("a");
        body.provenance = Some(provenance("X", "prod"));
        let error = check_write("a", &body, &who("u", &["sales"], false))
            .expect_err("an upper-case bundle name is refused");
        assert_eq!(
            error,
            "the bundle name must be 3 to 40 lower-case letters, digits and dashes"
        );
    }

    #[test]
    fn a_write_refuses_a_bad_revision() {
        let mut body = body_named("a");
        body.provenance = Some(Provenance {
            revision: Some("xyz".to_string()),
            ..provenance("taxi", "prod")
        });
        let error = check_write("a", &body, &who("u", &["sales"], false))
            .expect_err("a non-hex revision is refused");
        assert_eq!(
            error,
            "the revision must be 7 to 64 hex digits, with -dirty appended when the working tree had uncommitted changes"
        );
    }

    #[test]
    fn the_resource_of_a_stamped_write_carries_the_bundle_and_target() {
        let planned = check_write("a", &body_named("a"), &who("u", &["sales"], false))
            .expect("the body is accepted");
        let stamp = provenance("taxi", "prod");
        let resource = stream_resource("a", &planned, "alice", Some(&stamp));
        assert_eq!(
            resource.pointer("/metadata/labels/stardelt.io~1bundle"),
            Some(&json!("taxi"))
        );
        assert_eq!(
            resource.pointer("/metadata/labels/stardelt.io~1target"),
            Some(&json!("prod"))
        );
        assert_eq!(
            resource.pointer("/metadata/labels/app.kubernetes.io~1managed-by"),
            Some(&json!("stardelt-nova")),
            "Nova's own labels stay"
        );
        let deployment = deployment_of(&resource).expect("the stamp is read back");
        assert_eq!(deployment.bundle, "taxi");
        assert_eq!(deployment.target, "prod");
        assert_eq!(deployment.deployed_by.as_deref(), Some("alice"));
    }

    #[test]
    fn a_stamped_stream_view_names_its_deployment() {
        let planned = check_write("a", &body_named("a"), &who("u", &["sales"], false))
            .expect("the body is accepted");
        let stamped = stream_resource("a", &planned, "alice", Some(&provenance("taxi", "prod")));
        let view = stream_view(&stamped, &who("u", &["sales"], false));
        let deployment = view.deployment.expect("a stamped stream shows its deploy");
        assert_eq!(deployment.bundle, "taxi");
        assert_eq!(deployment.target, "prod");

        let plain = stream_resource("a", &planned, "alice", None);
        let view = stream_view(&plain, &who("u", &["sales"], false));
        assert!(view.deployment.is_none(), "an unstamped stream has none");
    }

    #[test]
    fn a_stream_digest_tracks_what_a_deploy_decides() {
        let planned = check_write("a", &body_named("a"), &who("u", &["sales"], false))
            .expect("the body is accepted");
        let stamped = stream_resource("a", &planned, "alice", Some(&provenance("taxi", "prod")));
        let tail = |resource: &Value| {
            resource
                .pointer("/metadata/annotations/stardelt.io~1spec-digest")
                .and_then(Value::as_str)
                .expect("the stamp carries a digest")
                .to_string()
        };
        let before = tail(&stamped);

        // Stopping a stream is not a change to it.
        let mut stopped = stamped.clone();
        stopped["spec"]["stopped"] = json!(true);
        assert_eq!(stream_spec_digest(&stopped), before);

        // A different sink table is a change a later deploy would overwrite.
        let mut edited = stamped.clone();
        edited["spec"]["sink"]["table"] = json!("another_table");
        assert_ne!(stream_spec_digest(&edited), before);
    }

    #[test]
    fn an_edited_stream_says_modified() {
        let planned = check_write("a", &body_named("a"), &who("u", &["sales"], false))
            .expect("the body is accepted");
        let stamped = stream_resource("a", &planned, "alice", Some(&provenance("taxi", "prod")));
        let plain = stream_view(&stamped, &who("u", &["sales"], false));
        assert_eq!(
            plain
                .deployment
                .expect("a stamped stream shows its deploy")
                .modified,
            None
        );

        let mut edited = stamped.clone();
        edited["spec"]["sink"]["table"] = json!("another_table");
        let changed = stream_view(&edited, &who("u", &["sales"], false));
        assert_eq!(
            changed
                .deployment
                .expect("the stamp survives the edit")
                .modified,
            Some(true)
        );
    }

    mod fake_kube {
        use std::sync::{Arc, Mutex};

        use axum::{
            Json, Router,
            extract::{Path, State},
            http::StatusCode,
            routing::get,
        };
        use serde_json::{Value, json};

        pub struct Fake {
            pub items: Vec<Value>,
            pub patches: Vec<Value>,
            pub deletes: Vec<String>,
            pub catalogs: Vec<Value>,
        }

        type Shared = Arc<Mutex<Fake>>;

        /// A `Catalog` object as the API server hands it over, with the `spec.grants` the sink
        /// pre-flight reads.
        pub fn catalog_with_grants(name: &str, grants: &[(&str, &str)]) -> Value {
            json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Catalog",
                "metadata": {"name": name},
                "spec": {
                    "grants": grants
                        .iter()
                        .map(|(group, verb)| json!({"group": group, "verb": verb}))
                        .collect::<Vec<_>>(),
                }
            })
        }

        fn failure(code: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
            (
                code,
                Json(json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "message": message,
                    "code": code.as_u16()
                })),
            )
        }

        async fn catalog_one(
            State(state): State<Shared>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            let state = state.lock().unwrap();
            state
                .catalogs
                .iter()
                .find(|catalog| catalog["metadata"]["name"] == name)
                .cloned()
                .map(Json)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, "not found"))
        }

        async fn one(
            State(state): State<Shared>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            let state = state.lock().unwrap();
            state
                .items
                .iter()
                .find(|item| item["metadata"]["name"] == name)
                .cloned()
                .map(Json)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, "not found"))
        }

        async fn patch_one(
            State(state): State<Shared>,
            Path((_namespace, name)): Path<(String, String)>,
            body: String,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            let body: Value = serde_json::from_str(&body)
                .map_err(|_| failure(StatusCode::BAD_REQUEST, "not json"))?;
            let mut state = state.lock().unwrap();
            state.patches.push(body.clone());
            let item = state
                .items
                .iter_mut()
                .find(|item| item["metadata"]["name"] == name)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, "not found"))?;
            if let Some(stopped) = body.pointer("/spec/stopped").and_then(Value::as_bool) {
                item["spec"]["stopped"] = json!(stopped);
            }
            Ok(Json(item.clone()))
        }

        async fn delete_one(
            State(state): State<Shared>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
            let mut state = state.lock().unwrap();
            state.deletes.push(name.clone());
            let index = state
                .items
                .iter()
                .position(|item| item["metadata"]["name"] == name)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, "not found"))?;
            let item = state.items.remove(index);
            Ok((StatusCode::OK, Json(item)))
        }

        async fn create_one(
            State(state): State<Shared>,
            Path(_namespace): Path<String>,
            body: String,
        ) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
            let body: Value = serde_json::from_str(&body)
                .map_err(|_| failure(StatusCode::BAD_REQUEST, "not json"))?;
            let mut state = state.lock().unwrap();
            state.items.push(body.clone());
            Ok((StatusCode::CREATED, Json(body)))
        }

        pub async fn start_with_patch(items: Vec<Value>) -> (kube::Client, Shared) {
            start_with_catalogs(
                items,
                vec![catalog_with_grants("shared", &[("sales", "write")])],
            )
            .await
        }

        /// The same fake API server, with the `Catalog` objects the sink pre-flight reads by
        /// name.
        pub async fn start_with_catalogs(
            items: Vec<Value>,
            catalogs: Vec<Value>,
        ) -> (kube::Client, Shared) {
            let shared = Arc::new(Mutex::new(Fake {
                items,
                patches: Vec::new(),
                deletes: Vec::new(),
                catalogs,
            }));
            let app = Router::new()
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/streamapps",
                    get(|| async {
                        Json(json!({"apiVersion":"stardelt.io/v1alpha1","kind":"StreamAppList","items":[]}))
                    })
                    .post(create_one),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/streamapps/{name}",
                    get(one).patch(patch_one).delete(delete_one),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/catalogs/{name}",
                    get(catalog_one),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/serviceprincipals",
                    get(|| async {
                        Json(json!({
                            "apiVersion": "stardelt.io/v1alpha1",
                            "kind": "ServicePrincipalList",
                            "items": [
                                {
                                    "metadata": {"name": "pipeline-sales", "namespace": "stardelt"},
                                    "spec": {"ownerGroup": "sales"},
                                    "status": {"ready": true}
                                },
                                {
                                    "metadata": {"name": "pipeline-marketing", "namespace": "stardelt"},
                                    "spec": {"ownerGroup": "marketing"},
                                    "status": {"ready": true}
                                }
                            ]
                        }))
                    }),
                )
                .with_state(shared.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let url = format!("http://{addr}").parse().unwrap();
            let client = kube::Client::try_from(kube::Config::new(url)).expect("client");
            (client, shared)
        }
    }

    /// A pretend engine for the sink pre-flight: `POST /v1/statement` answers FINISHED, or
    /// Trino's `TABLE_NOT_FOUND` when the statement names one of `missing`. It records each
    /// statement and the `Authorization` header it arrived with.
    mod fake_trino {
        use std::sync::{Arc, Mutex};

        use axum::{Json, Router, extract::State, http::HeaderMap, routing::post};
        use serde_json::{Value, json};

        pub struct Fake {
            missing: Vec<String>,
            pub statements: Mutex<Vec<String>>,
            pub authorizations: Mutex<Vec<String>>,
        }

        async fn statement(
            State(fake): State<Arc<Fake>>,
            headers: HeaderMap,
            body: String,
        ) -> Json<Value> {
            fake.statements.lock().unwrap().push(body.clone());
            if let Some(authorization) = headers
                .get("authorization")
                .and_then(|value| value.to_str().ok())
            {
                fake.authorizations
                    .lock()
                    .unwrap()
                    .push(authorization.to_string());
            }
            if fake
                .missing
                .iter()
                .any(|table| body.contains(table.as_str()))
            {
                return Json(json!({
                    "id": "query_1",
                    "error": {
                        "errorName": "TABLE_NOT_FOUND",
                        "message": "line 1:15: Table does not exist"
                    },
                    "stats": {"state": "FAILED"}
                }));
            }
            Json(json!({
                "id": "query_1",
                "columns": [{"name": "_col0", "type": "integer"}],
                "data": [],
                "stats": {"state": "FINISHED"}
            }))
        }

        pub async fn start(missing: &[&str]) -> (String, Arc<Fake>) {
            let fake = Arc::new(Fake {
                missing: missing.iter().map(|table| table.to_string()).collect(),
                statements: Mutex::new(Vec::new()),
                authorizations: Mutex::new(Vec::new()),
            });
            let app = Router::new()
                .route("/v1/statement", post(statement))
                .with_state(Arc::clone(&fake));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            (format!("http://{addr}"), fake)
        }
    }

    /// A state that talks to the fake engine and has a cluster client: the sink pre-flight
    /// reads the `Catalog` and `ServicePrincipal` resources from the fake API server and the
    /// table from the fake engine.
    fn state_with(trino: &str, kube: kube::Client) -> std::sync::Arc<crate::AppState> {
        let mut state = crate::router_tests::catalog_scope_test_state(trino, "http://127.0.0.1:1");
        std::sync::Arc::get_mut(&mut state)
            .expect("a fresh state")
            .kube = Some(kube);
        state
    }

    #[tokio::test]
    async fn a_missing_sink_table_is_a_sentence_in_the_validate_answer() {
        let (client, _) = fake_kube::start_with_patch(vec![]).await;
        let (trino, _) = fake_trino::start(&["pegelonline_measurements"]).await;
        let state = state_with(&trino, client);
        let answer = validate_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            body_named("demo"),
        )
        .await
        .expect("a verdict, not a cluster error");
        assert!(!answer.ok);
        assert_eq!(
            answer.errors[0].message,
            "the sink table `silver.pegelonline_measurements` does not exist in catalog `shared` — create it first; the stream writes into it"
        );
    }

    #[tokio::test]
    async fn a_group_without_a_write_grant_on_the_sink_catalog_is_refused() {
        let (client, _) = fake_kube::start_with_catalogs(
            vec![],
            vec![fake_kube::catalog_with_grants(
                "shared",
                &[("analytics", "write")],
            )],
        )
        .await;
        let (trino, fake) = fake_trino::start(&[]).await;
        let state = state_with(&trino, client);
        let answer = validate_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            body_named("demo"),
        )
        .await
        .expect("a verdict, not a cluster error");
        assert!(!answer.ok);
        assert_eq!(
            answer.errors[0].message,
            "your groups have no write grant on catalog `shared` — the sink table `silver.pegelonline_measurements` lives there; ask the catalog owner for a write grant"
        );
        assert!(
            fake.statements.lock().unwrap().is_empty(),
            "a refused grant is asked before the engine"
        );
    }

    #[tokio::test]
    async fn a_granted_group_and_an_existing_sink_table_are_accepted() {
        let (client, _) = fake_kube::start_with_patch(vec![]).await;
        let (trino, fake) = fake_trino::start(&[]).await;
        let state = state_with(&trino, client);
        let answer = validate_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            body_named("demo"),
        )
        .await
        .expect("a verdict, not a cluster error");
        assert!(answer.ok);
        assert!(answer.errors.is_empty());
        let statements = fake.statements.lock().unwrap().clone();
        assert_eq!(statements.len(), 1, "one read-only check");
        assert_eq!(
            statements[0],
            "SELECT 1 FROM \"shared\".\"silver\".\"pegelonline_measurements\" LIMIT 0"
        );
    }

    #[tokio::test]
    async fn the_sink_pre_flight_asks_the_engine_as_the_caller() {
        let (client, _) = fake_kube::start_with_patch(vec![]).await;
        let (trino, fake) = fake_trino::start(&[]).await;
        let mut state = state_with(&trino, client);
        std::sync::Arc::get_mut(&mut state)
            .expect("a fresh state")
            .forward_identity = true;
        let ns = crate::cluster::namespace();
        put_stream(
            &state,
            &who("u", &["sales"], false),
            Some(crate::auth::Secret::new("caller-token")),
            &ns,
            "demo",
            body_named("demo"),
        )
        .await
        .expect("the table exists and the grant is there");
        assert_eq!(
            fake.authorizations.lock().unwrap().clone(),
            vec!["Bearer caller-token".to_string()],
            "the engine is asked with the caller's own token"
        );
    }

    #[tokio::test]
    async fn an_engine_that_does_not_answer_is_502_not_a_sink_sentence() {
        let (client, _) = fake_kube::start_with_patch(vec![]).await;
        let state = state_with("http://127.0.0.1:1", client);
        let err = validate_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            body_named("demo"),
        )
        .await
        .expect_err("the engine did not answer");
        assert_eq!(err.status(), StatusCode::BAD_GATEWAY);
        assert_eq!(err.message(), crate::trino::ENGINE_UNREACHABLE);
    }

    #[tokio::test]
    async fn a_put_with_a_missing_sink_table_writes_nothing() {
        let (client, shared) = fake_kube::start_with_patch(vec![]).await;
        let (trino, _) = fake_trino::start(&["pegelonline_measurements"]).await;
        let state = state_with(&trino, client);
        let ns = crate::cluster::namespace();
        let err = put_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            &ns,
            "demo",
            body_named("demo"),
        )
        .await
        .expect_err("the sink table does not exist");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            "the sink table `silver.pegelonline_measurements` does not exist in catalog `shared` — create it first; the stream writes into it"
        );
        let shared = shared.lock().unwrap();
        assert!(shared.items.is_empty(), "nothing may be created");
        assert!(shared.patches.is_empty(), "nothing may be patched");
    }

    #[tokio::test]
    async fn an_owner_may_patch_and_the_merge_body_sets_stopped() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        let view = patch_stream(&state, &who("u", &["sales"], false), &ns, "demo", true)
            .await
            .expect("owner may patch");
        assert!(view.stopped);
        assert_eq!(view.name, "demo");
        let patches = shared.lock().unwrap().patches.clone();
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0], json!({"spec": {"stopped": true}}));
    }

    #[tokio::test]
    async fn a_member_of_another_group_gets_404() {
        let (client, _) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        let err = patch_stream(&state, &who("u", &["marketing"], false), &ns, "demo", true)
            .await
            .expect_err("outsider gets 404");
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn an_owner_may_delete_a_stream_and_it_is_recorded() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        remove_stream(&state, &who("u", &["sales"], false), &ns, "demo")
            .await
            .expect("the owner may delete the stream");
        assert_eq!(shared.lock().unwrap().deletes, vec!["demo".to_string()]);
    }

    #[tokio::test]
    async fn a_member_of_another_group_may_not_delete_a_stream() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        let err = remove_stream(&state, &who("u", &["marketing"], false), &ns, "demo")
            .await
            .expect_err("an outsider gets 404");
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        assert!(
            shared.lock().unwrap().deletes.is_empty(),
            "nothing may be deleted"
        );
    }

    #[tokio::test]
    async fn deleting_a_stream_that_is_already_gone_is_success() {
        let (client, shared) = fake_kube::start_with_patch(vec![]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        remove_stream(&state, &who("u", &["sales"], false), &ns, "vanished")
            .await
            .expect("already gone is success");
        assert!(
            shared.lock().unwrap().deletes.is_empty(),
            "nothing may be deleted"
        );
    }

    #[tokio::test]
    async fn a_member_of_another_group_may_not_overwrite_a_stream() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        let mut body = body_named("demo");
        body.owner_group = "marketing".to_string();
        let err = put_stream(
            &state,
            &who("u", &["marketing"], false),
            None,
            &ns,
            "demo",
            body,
        )
        .await
        .expect_err("an outsider may not overwrite the stream");
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        assert!(
            shared.lock().unwrap().patches.is_empty(),
            "nothing may be written"
        );
    }

    #[tokio::test]
    async fn the_group_of_an_existing_stream_cannot_change() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let ns = crate::cluster::namespace();
        let mut body = body_named("demo");
        body.owner_group = "marketing".to_string();
        let err = put_stream(
            &state,
            &who("u", &["sales", "marketing"], false),
            None,
            &ns,
            "demo",
            body,
        )
        .await
        .expect_err("an update may not move the stream");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            err.message(),
            "the group of an existing stream cannot change"
        );
        assert!(shared.lock().unwrap().patches.is_empty());
    }

    #[tokio::test]
    async fn an_owner_may_overwrite_their_own_stream() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let (trino, _) = fake_trino::start(&[]).await;
        let state = state_with(&trino, client);
        let ns = crate::cluster::namespace();
        let view = put_stream(
            &state,
            &who("u", &["sales"], false),
            None,
            &ns,
            "demo",
            body_named("demo"),
        )
        .await
        .expect("the owner may overwrite");
        assert_eq!(view.name, "demo");
        let patches = shared.lock().unwrap().patches.clone();
        assert_eq!(patches.len(), 1);
        assert_eq!(
            patches[0]["spec"]["source"]["topic"],
            json!("pegelonline.measurements")
        );
        assert_eq!(
            patches[0]["metadata"]["labels"]["stardelt.io/owner-group"],
            json!("sales")
        );
    }

    /// The shape a deployment row stores for a stream: the `StreamWrite` body plus its `kind`.
    fn stored_document(body: StreamWrite) -> Value {
        let mut document = serde_json::to_value(body).expect("a body serializes");
        document["kind"] = json!("StreamApp");
        document
    }

    #[tokio::test]
    async fn a_stored_stream_document_on_an_empty_cluster_is_created() {
        let (client, shared) = fake_kube::start_with_patch(vec![]).await;
        let (trino, _) = fake_trino::start(&[]).await;
        let state = state_with(&trino, client);
        let action = apply_stream_document(
            &state,
            &who("u", &["sales"], false),
            None,
            &stored_document(body_named("demo")),
        )
        .await
        .expect("the document replays");
        assert_eq!(action, "created");
        let items = shared.lock().unwrap().items.clone();
        assert_eq!(items.len(), 1);
        assert_eq!(items[0]["metadata"]["name"], json!("demo"));
        assert_eq!(items[0]["spec"]["ownerGroup"], json!("sales"));
    }

    #[tokio::test]
    async fn a_stored_stream_document_over_an_existing_stream_is_updated() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let (trino, _) = fake_trino::start(&[]).await;
        let state = state_with(&trino, client);
        let action = apply_stream_document(
            &state,
            &who("u", &["sales"], false),
            None,
            &stored_document(body_named("demo")),
        )
        .await
        .expect("the document replays");
        assert_eq!(action, "updated");
        let patches = shared.lock().unwrap().patches.clone();
        assert_eq!(patches.len(), 1, "exactly one merge body");
        assert_eq!(
            patches[0]["spec"]["source"]["topic"],
            json!("pegelonline.measurements")
        );
    }

    #[tokio::test]
    async fn a_stored_stream_document_of_another_group_is_the_writes_own_400() {
        let (client, shared) = fake_kube::start_with_patch(vec![]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let err = apply_stream_document(
            &state,
            &who("u", &["sales"], false),
            None,
            &stored_document(StreamWrite {
                owner_group: "marketing".to_string(),
                ..body_named("demo")
            }),
        )
        .await
        .expect_err("a group the caller is not in is refused");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert_eq!(err.message(), "you are not a member of the group marketing");
        let shared = shared.lock().unwrap();
        assert!(shared.items.is_empty(), "nothing may be created");
        assert!(shared.patches.is_empty(), "nothing may be patched");
    }

    #[tokio::test]
    async fn a_stored_stream_document_without_a_source_no_longer_fits_a_stream() {
        let (client, _) = fake_kube::start_with_patch(vec![]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let mut document = stored_document(body_named("demo"));
        document.as_object_mut().unwrap().remove("source");
        let err = apply_stream_document(&state, &who("u", &["sales"], false), None, &document)
            .await
            .expect_err("a document without a source is refused");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
        assert!(
            err.message()
                .starts_with("the recorded document no longer fits a stream"),
            "the sentence names the stream: {}",
            err.message()
        );
    }

    #[tokio::test]
    async fn a_foreign_namespace_gets_404() {
        let (client, shared) = fake_kube::start_with_patch(vec![app("demo", "sales")]).await;
        let state = crate::router_tests::test_state_with_kube(client);
        let err = patch_stream(&state, &who("u", &["sales"], false), "other", "demo", true)
            .await
            .expect_err("foreign namespace gets 404");
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
        assert!(shared.lock().unwrap().patches.is_empty());
    }
}
