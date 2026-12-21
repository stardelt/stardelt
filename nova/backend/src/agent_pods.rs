//! The managed agent pod a person starts from the Agent panel (#2384 slice 3b-i): Nova owns the
//! `AgentPod` resource — it creates one per person, stops it on request and keeps the
//! `status.lastUsedAt` heartbeat the operator's idle stop reads. The operator renders the
//! ServiceAccount, the Pod and the egress-only NetworkPolicy (#2481); Nova never touches those.
//!
//! The resource is named from the person's `sub` (sha256, the first 16 hex characters): one
//! person has at most one pod, two requests never race to different names, and the name repeats
//! no identity-provider value. `spec.groups` is the person's last-known groups filtered to what
//! the schema accepts: the pod's real identity is resolved from the person's live session, never
//! from this copy.
//!
//! `NOVA_AGENT_IMAGE` is the switch: empty means managed agent pods are not configured and every
//! route answers 503 with that sentence.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use kube::api::{Api, ApiResource, DeleteParams, DynamicObject, Patch, PatchParams, PostParams};
use kube::core::{ObjectMeta, TypeMeta};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use stardelt_crds::agent_pod::AgentPod;
use utoipa::ToSchema;

use crate::AppState;
use crate::api_json::ApiJson;
use crate::auth::Principal;
use crate::cluster::namespace;
use crate::error::Fail;
use crate::pipelines::{ResourceError, answer, resource_fail};

/// The resource name a person's pod has: the first 16 hex characters of `sha256(sub)`. A DNS
/// label, stable across sessions, and it repeats no identity-provider value.
pub(crate) fn name_for(sub: &str) -> String {
    let digest = Sha256::digest(sub.as_bytes());
    digest[..8]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// The annotation the operator reads to mount the pod's door credential (#2384 hardening).
const DOOR_TOKEN_ANNOTATION: &str = "stardelt.io/door-token";

/// The token the pod's door requires: 24 random bytes as 48 lower-case hex characters, the same
/// shape the operator's `generate_secret` uses. Nova holds it and sends it as
/// `Authorization: Bearer …`; the operator mounts it into the pod as `STARDELT_DOOR_TOKEN`.
fn door_token() -> Result<String, getrandom::Error> {
    let mut bytes = [0u8; 24];
    getrandom::fill(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

/// The groups the schema accepts: 1–64 letters, digits and `.`, `_`, `-`, starting with a letter
/// or digit, no repeats, at most 32. Everything else is dropped (the copy is informational; the
/// pod's identity comes from the person's live session).
fn groups_for(groups: &[String]) -> Vec<String> {
    let mut kept: Vec<String> = Vec::new();
    for group in groups {
        let bytes = group.as_bytes();
        let ok = !bytes.is_empty()
            && bytes.len() <= 64
            && bytes[0].is_ascii_alphanumeric()
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if ok && !kept.contains(group) && kept.len() < 32 {
            kept.push(group.clone());
        }
    }
    kept
}

/// Whether this person may have a managed pod: administrators always, otherwise anyone
/// with at least one group that is not the visitors role. Dev mode's administrator has no
/// groups and is still allowed (Identity::is_admin).
fn may_start_a_pod(who: &crate::auth::Identity) -> bool {
    who.is_admin
        || who
            .groups
            .iter()
            .any(|group| group != "visitors" && group != "/visitors")
}

/// The `AgentPod` resources of Nova's namespace. `None` without a cluster connection.
fn agent_pods_api(state: &AppState) -> Result<Api<DynamicObject>, Fail> {
    let Some(client) = state.kube.clone() else {
        return Err(Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "no cluster connection: Nova cannot manage agent pods here",
        ));
    };
    Ok(Api::namespaced_with(
        client,
        &namespace(),
        &ApiResource::erase::<AgentPod>(&()),
    ))
}

/// The 503 sentence while the platform runs no managed agent pods. The setting that turns them
/// on (`NOVA_AGENT_IMAGE`) is in the route descriptions for administrators, not in the answer.
const AGENT_PODS_OFF: &str =
    "managed agent pods are not switched on for this platform; an administrator can turn them on";

/// The configured agent harness image, or the 503 that says they are off.
fn agent_image(state: &AppState) -> Result<&str, Fail> {
    state
        .agent_image
        .as_deref()
        .ok_or_else(|| Fail::new(StatusCode::SERVICE_UNAVAILABLE, AGENT_PODS_OFF))
}

fn unavailable(error: kube::Error) -> Fail {
    resource_fail(ResourceError::Unavailable(error.to_string()))
}

fn not_found() -> Fail {
    // Indistinguishable from a pod that never existed, and from another person's pod.
    Fail::new(StatusCode::NOT_FOUND, "not found")
}

/// Whether the resource is the caller's: `spec.owner` is the subject Nova wrote when it created
/// it, and the CRD keeps it fixed (`self.owner == oldSelf.owner`). The name is derived from the
/// subject too, but a name is not proof: an `AgentPod` written outside Nova under that name names
/// another owner, and Nova must neither use nor change it.
fn owned_by(object: &DynamicObject, sub: &str) -> bool {
    object.data.pointer("/spec/owner").and_then(Value::as_str) == Some(sub)
}

/// One of the caller's agent pods.
#[derive(Serialize, ToSchema)]
pub struct AgentPodView {
    /// The resource's name, derived from the person (`name_for`).
    pub name: String,
    /// `Pending`, `Running`, `Stopped` or `Failed`; empty before the operator's first reconcile.
    pub phase: String,
    /// The Pod the operator rendered, when there is one.
    #[serde(rename = "podName", skip_serializing_if = "Option::is_none")]
    pub pod_name: Option<String>,
    /// The heartbeat Nova last wrote, RFC 3339.
    #[serde(rename = "lastUsedAt", skip_serializing_if = "Option::is_none")]
    pub last_used_at: Option<String>,
    /// Minutes without a call before the operator stops the pod.
    #[serde(rename = "idleStopMinutes")]
    pub idle_stop_minutes: i64,
    /// The model endpoint the pod reaches through Nova.
    #[serde(rename = "modelEndpoint")]
    pub model_endpoint: String,
    /// The operator's reason while the phase is `Failed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// `POST /api/agent-pods`.
#[derive(Deserialize, ToSchema)]
pub struct AgentPodRequest {
    /// Name of a `ModelEndpoint` in Nova's namespace.
    #[serde(rename = "modelEndpoint")]
    pub model_endpoint: String,
    /// Minutes without a call before the operator stops the pod (1–1440, default 60).
    #[serde(default, rename = "idleStopMinutes")]
    pub idle_stop_minutes: Option<i64>,
}

/// One object as a view; absent fields take the CRD's defaults.
fn view_of(object: &DynamicObject) -> Result<AgentPodView, Fail> {
    let value = serde_json::to_value(object)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    let status = value.get("status").unwrap_or(&Value::Null);
    let spec = value.get("spec").unwrap_or(&Value::Null);
    Ok(AgentPodView {
        name: value
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        phase: status
            .get("phase")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        pod_name: status
            .get("podName")
            .and_then(Value::as_str)
            .map(str::to_string),
        last_used_at: status
            .get("lastUsedAt")
            .and_then(Value::as_str)
            .map(str::to_string),
        idle_stop_minutes: spec
            .get("idleStopMinutes")
            .and_then(Value::as_i64)
            .unwrap_or(60),
        model_endpoint: spec
            .get("modelEndpoint")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        message: status
            .get("message")
            .and_then(Value::as_str)
            .map(str::to_string),
    })
}

/// The `DynamicObject` a create writes. The door token travels in `metadata.annotations`, which
/// only Nova's own `agentpods get` Role and the operator's ClusterRole can read: a `secrets`
/// grant would expose every credential in the namespace instead (#2384 hardening).
fn object_for(name: &str, spec: Value, token: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "stardelt.io/v1alpha1".into(),
            kind: "AgentPod".into(),
        }),
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(namespace()),
            annotations: Some(BTreeMap::from([(
                DOOR_TOKEN_ANNOTATION.to_string(),
                token.to_string(),
            )])),
            ..Default::default()
        },
        data: json!({ "spec": spec }),
    }
}

/// Who the caller is: the signed-in principal, or the dev-mode administrator.
fn actor(principal: Option<Extension<Principal>>, state: &AppState) -> crate::auth::Identity {
    crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0))
}

/// `GET /api/agent-pods`: the caller's own pod, an empty list when there is none.
#[utoipa::path(
    get,
    operation_id = "agent_pods_list",
    path = "/api/agent-pods",
    tag = "internal",
    description = "The managed agent pod the caller owns: zero or one row. The pod is named from the caller's subject (sha256, first 16 hex characters) and carries the operator's `phase`, the rendered `podName`, the heartbeat `lastUsedAt`, the `idleStopMinutes` and the `modelEndpoint`; `message` is the operator's reason while the phase is `Failed`. Answers `503` when the platform sets no `NOVA_AGENT_IMAGE`.",
    responses(
        (status = 200, description = "The caller's pods (at most one)", body = Vec<AgentPodView>),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, or there is no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
) -> Response {
    let result = async {
        agent_image(&state)?;
        let api = agent_pods_api(&state)?;
        let who = actor(principal, &state);
        let name = name_for(&who.sub);
        let objects = api
            .list(&kube::api::ListParams::default())
            .await
            .map_err(unavailable)?;
        let mut pods = Vec::new();
        for object in objects.items {
            if object.metadata.name.as_deref() == Some(name.as_str()) && owned_by(&object, &who.sub)
            {
                pods.push(view_of(&object)?);
            }
        }
        Ok(pods)
    }
    .await;
    answer(result)
}

/// `POST /api/agent-pods`: create the caller's pod, or make the existing one follow the panel.
#[utoipa::path(
    post,
    operation_id = "agent_pods_create",
    path = "/api/agent-pods",
    tag = "internal",
    description = "Create the caller's managed agent pod, or bring the existing one up to date. One pod per person, named from their subject. A pod the operator marked `Stopped` or `Failed` is deleted and created again (the controller never resurrects one); a `Running` pod whose `modelEndpoint` differs is merge-patched so it follows the model picker. `idleStopMinutes` is 1–1440 (default 60). Answers `503` when the platform sets no `NOVA_AGENT_IMAGE`.",
    responses(
        (status = 200, description = "The caller's pod, created or updated", body = AgentPodView),
        (status = 400, description = "`idleStopMinutes` is outside 1–1440", body = crate::openapi::ErrorResponse),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller is not in a team", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The pod changed while it was created", body = crate::openapi::ErrorResponse),
        (status = 429, description = "20 managed agent pods are already active", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, or there is no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn create(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    body: ApiJson<AgentPodRequest>,
) -> Response {
    answer(create_pod(&state, principal, body.0).await)
}

async fn create_pod(
    state: &AppState,
    principal: Option<Extension<Principal>>,
    body: AgentPodRequest,
) -> Result<AgentPodView, Fail> {
    let image = agent_image(state)?;
    let idle = body.idle_stop_minutes.unwrap_or(60);
    if !(1..=1440).contains(&idle) {
        return Err(Fail::new(
            StatusCode::BAD_REQUEST,
            "idleStopMinutes must be between 1 and 1440",
        ));
    }
    let api = agent_pods_api(state)?;
    let who = actor(principal, state);
    if !may_start_a_pod(&who) {
        return Err(Fail::new(
            StatusCode::FORBIDDEN,
            "managed agent pods are for members of a team; ask an administrator to add you to a group",
        ));
    }
    let name = name_for(&who.sub);
    let pods = api
        .list(&kube::api::ListParams::default())
        .await
        .map_err(unavailable)?;
    let active = pods
        .items
        .iter()
        .filter(|object| {
            let phase = object
                .data
                .pointer("/status/phase")
                .and_then(Value::as_str)
                .unwrap_or_default();
            phase != "Stopped" && phase != "Failed"
        })
        .count();
    // The caller's own pod is brought up to date, not counted as a new one: it may be
    // `Stopped`/`Failed` (deleted and created again below) or already `Running`.
    let own_pod_listed = pods.items.iter().any(|object| {
        object.metadata.name.as_deref() == Some(name.as_str()) && owned_by(object, &who.sub)
    });
    if active >= MAX_ACTIVE_AGENT_PODS && !own_pod_listed {
        return Err(Fail::new(
            StatusCode::TOO_MANY_REQUESTS,
            format!(
                "the platform runs at most {MAX_ACTIVE_AGENT_PODS} managed agent pods at a time; stop one and try again"
            ),
        ));
    }
    let model_endpoint = body.model_endpoint;
    let spec = json!({
        "owner": who.sub,
        "groups": groups_for(&who.groups),
        "image": image,
        "modelEndpoint": &model_endpoint,
        "idleStopMinutes": idle,
    });
    let existing = match api.get(&name).await {
        Ok(object) => Some(object),
        Err(kube::Error::Api(er)) if er.code == 404 => None,
        Err(other) => return Err(unavailable(other)),
    };
    let make = || {
        let token = door_token().map_err(|_| {
            Fail::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "the platform cannot generate a door credential for your managed pod",
            )
        })?;
        Ok::<_, Fail>((token, spec.clone()))
    };
    let Some(existing) = existing else {
        let (token, spec) = make()?;
        return create_object(&api, &name, spec, &token).await;
    };
    if !owned_by(&existing, &who.sub) {
        tracing::warn!(agent_pod = %name, "an AgentPod under the caller's name names another owner; refusing it");
        return Err(Fail::new(
            StatusCode::CONFLICT,
            "a managed pod under your name belongs to someone else; ask an administrator to remove it",
        ));
    }
    let value = serde_json::to_value(&existing)
        .map_err(|e| resource_fail(ResourceError::Unavailable(e.to_string())))?;
    let phase = value
        .pointer("/status/phase")
        .and_then(Value::as_str)
        .unwrap_or_default();
    // A Pod's environment cannot change in place, so a running pod without the annotation would
    // keep a door that refuses the token. Delete and create again, as for `Stopped`/`Failed`:
    // there are no such objects today, and the branch makes the upgrade safe.
    let door_token_on = value
        .pointer("/metadata/annotations")
        .and_then(|annotations| annotations.get(DOOR_TOKEN_ANNOTATION))
        .and_then(Value::as_str)
        .is_some_and(|token| !token.trim().is_empty());
    if phase == "Stopped" || phase == "Failed" || !door_token_on {
        api.delete(&name, &DeleteParams::default())
            .await
            .map_err(|e| match e {
                kube::Error::Api(er) if er.code == 404 => not_found(),
                other => unavailable(other),
            })?;
        let (token, spec) = make()?;
        return create_object(&api, &name, spec, &token).await;
    }
    let current = value
        .pointer("/spec/modelEndpoint")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if current != model_endpoint.as_str() {
        let patched = api
            .patch(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({
                    "spec": {"modelEndpoint": model_endpoint, "idleStopMinutes": idle}
                })),
            )
            .await
            .map_err(|e| match e {
                kube::Error::Api(er) if er.code == 404 => not_found(),
                other => unavailable(other),
            })?;
        return view_of(&patched);
    }
    view_of(&existing)
}

async fn create_object(
    api: &Api<DynamicObject>,
    name: &str,
    spec: Value,
    token: &str,
) -> Result<AgentPodView, Fail> {
    let created = api
        .create(&PostParams::default(), &object_for(name, spec, token))
        .await
        .map_err(|e| match e {
            kube::Error::Api(er) if er.code == 409 => Fail::new(
                StatusCode::CONFLICT,
                "the agent pod changed while it was created",
            ),
            other => unavailable(other),
        })?;
    view_of(&created)
}

/// `POST /api/agent-pods/{name}/heartbeat`: write `status.lastUsedAt`, which the idle stop reads.
#[utoipa::path(
    post,
    operation_id = "agent_pods_heartbeat",
    path = "/api/agent-pods/{name}/heartbeat",
    tag = "internal",
    description = "Write `status.lastUsedAt` on the caller's own pod: the heartbeat the operator's idle stop counts from. A name that is not the caller's answers `404`. Answers `503` when the platform sets no `NOVA_AGENT_IMAGE`.",
    params(
        ("name" = String, Path, description = "The pod's name (`name_for` the caller's subject)"),
    ),
    responses(
        (status = 204, description = "The heartbeat was written"),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such pod, or it is not the caller's", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, or there is no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn heartbeat(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
) -> Response {
    match heartbeat_pod(&state, principal, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(fail) => fail.into_response(),
    }
}

async fn heartbeat_pod(
    state: &AppState,
    principal: Option<Extension<Principal>>,
    name: &str,
) -> Result<(), Fail> {
    agent_image(state)?;
    let api = agent_pods_api(state)?;
    let who = actor(principal, state);
    if name != name_for(&who.sub) {
        return Err(not_found());
    }
    let now = crate::rfc3339::rfc3339_utc(std::time::SystemTime::now());
    api.patch_status(
        name,
        &PatchParams::default(),
        &Patch::Merge(json!({"status": {"lastUsedAt": now}})),
    )
    .await
    .map_err(|e| match e {
        kube::Error::Api(er) if er.code == 404 => not_found(),
        other => unavailable(other),
    })?;
    Ok(())
}

/// `DELETE /api/agent-pods/{name}`: stop the caller's pod.
#[utoipa::path(
    delete,
    operation_id = "agent_pods_stop",
    path = "/api/agent-pods/{name}",
    tag = "internal",
    description = "Stop the caller's own managed agent pod by deleting the `AgentPod`: the operator then removes its Pod, ServiceAccount and NetworkPolicy. A name that is not the caller's answers `404`, never `403`. Answers `503` when the platform sets no `NOVA_AGENT_IMAGE`.",
    params(
        ("name" = String, Path, description = "The pod's name (`name_for` the caller's subject)"),
    ),
    responses(
        (status = 204, description = "The pod is being deleted"),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such pod, or it is not the caller's", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, or there is no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn stop(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
) -> Response {
    match stop_pod(&state, principal, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(fail) => fail.into_response(),
    }
}

async fn stop_pod(
    state: &AppState,
    principal: Option<Extension<Principal>>,
    name: &str,
) -> Result<(), Fail> {
    agent_image(state)?;
    let api = agent_pods_api(state)?;
    let who = actor(principal, state);
    if name != name_for(&who.sub) {
        return Err(not_found());
    }
    let object = api.get(name).await.map_err(|e| match e {
        kube::Error::Api(er) if er.code == 404 => not_found(),
        other => unavailable(other),
    })?;
    if !owned_by(&object, &who.sub) {
        return Err(not_found());
    }
    api.delete(name, &DeleteParams::default())
        .await
        .map_err(|e| match e {
            kube::Error::Api(er) if er.code == 404 => not_found(),
            other => unavailable(other),
        })?;
    Ok(())
}

/// The port `stardelt agent serve` listens on in the pod, and the Service's port (#2560).
const AGENT_PORT: i32 = 8080;
/// How long one ask request may take, end to end (#2944). It sits on the ask request alone,
/// never on the shared client: `reqwest`'s request timeout runs until the response body is
/// consumed, so a stream that stops mid-answer ends here instead of holding a Nova task for ever.
const ASK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(300);
/// How often `status.lastUsedAt` is refreshed while the answer streams (#2944). The idle stop
/// counts from that write, so a long answer is not cut by `idleStopMinutes`.
const ASK_HEARTBEAT_EVERY: std::time::Duration = std::time::Duration::from_secs(20);
/// The most managed agent pods that may be active (`Pending` or `Running`) at once (#2945).
const MAX_ACTIVE_AGENT_PODS: usize = 20;

/// Where one pod's door is (D5).
fn door_url(state: &AppState, agent: &str) -> String {
    match &state.agent_door {
        Some(template) => template.replace("{name}", agent),
        None => format!(
            "http://agent-{agent}.{}.svc.cluster.local:{AGENT_PORT}",
            crate::cluster::namespace()
        ),
    }
}

/// One SSE frame the relay parsed: its event name and its data payload, plus the exact
/// bytes to pass through when the event is not a proposal.
struct SseFrame {
    event: String,
    data: String,
    raw: Vec<u8>,
}

/// Split one buffered SSE frame off `buf` at the first blank line, or `None` when the
/// frame is not complete yet.
fn take_frame(buf: &mut Vec<u8>) -> Option<SseFrame> {
    let end = buf.windows(2).position(|pair| pair == b"\n\n")?;
    let raw: Vec<u8> = buf.drain(..end + 2).collect();
    let text = String::from_utf8_lossy(&raw);
    let mut event = String::new();
    let mut data_parts: Vec<String> = Vec::new();
    for line in text.split_terminator('\n') {
        let line = line.strip_suffix('\r').unwrap_or(line);
        if let Some(name) = line.strip_prefix("event:") {
            event = name.trim().to_string();
        } else if let Some(payload) = line.strip_prefix("data:") {
            data_parts.push(payload.strip_prefix(' ').unwrap_or(payload).to_string());
        }
    }
    Some(SseFrame {
        event,
        data: data_parts.join("\n"),
        raw,
    })
}

/// The harness events the relay passes on byte for byte. `proposal` is checked and becomes
/// Nova's own `pending` or `error`; every other name is dropped.
const POD_EVENTS: [&str; 3] = ["step", "answer", "error"];

/// `\r\n` becomes `\n` in place, so a frame is found at the same blank line the browser's
/// parser (`nova/frontend/src/sse.ts`) splits on. A lone `\r` at the end waits for the next
/// chunk.
fn normalise_line_ends(buf: &mut Vec<u8>) {
    let mut out = Vec::with_capacity(buf.len());
    let mut i = 0;
    while i < buf.len() {
        if buf[i] == b'\r' && buf.get(i + 1) == Some(&b'\n') {
            i += 1;
            continue;
        }
        out.push(buf[i]);
        i += 1;
    }
    *buf = out;
}

/// The `proposal` payload as steps and a reason; missing shapes become empty, so
/// `create_plan` answers its own validation sentence and the stream carries a `422`.
fn proposal_parts(payload: &Value) -> (Vec<Value>, String) {
    let steps = payload
        .get("steps")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let reason = payload
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    (steps, reason)
}

fn pending_event(pending: &crate::agent_actions::PendingAction) -> axum::body::Bytes {
    match serde_json::to_value(pending) {
        Ok(data) if !data.is_null() => {
            axum::body::Bytes::from(format!("event: pending\ndata: {data}\n\n"))
        }
        // `PendingAction` serializes by construction; a failure must never reach the page as
        // `data: null`, which the approval card cannot draw — it becomes a `422` instead.
        _ => error_event("the checked plan could not be shown", 422),
    }
}

fn error_event(sentence: &str, status: u16) -> axum::body::Bytes {
    let error = serde_json::to_string(sentence)
        .unwrap_or_else(|_| "\"the proposal was not checked\"".into());
    axum::body::Bytes::from(format!(
        "event: error\ndata: {{\"error\":{error},\"status\":{status}}}\n\n"
    ))
}

/// Relay the harness's `text/event-stream` to the browser: `step`, `answer` and `error`
/// pass through byte for byte (after `\r\n` becomes `\n`); every other event, and an unterminated frame at the end, is dropped, while a `proposal` is checked as the browser caller.
/// In `ask` mode it becomes an `error` with `status` 409; in `agent` mode the first is
/// checked (the browser caller's principal, never the pod's) and `Ok` becomes the stream's
/// single `pending` event, `Err` an `error` with `status` 422. A second `proposal` is a
/// `422`: one question proposes at most one plan.
fn relay<S, F, Fut>(
    stream: S,
    mode: String,
    on_proposal: F,
) -> impl futures::Stream<Item = Result<axum::body::Bytes, reqwest::Error>>
where
    S: futures::Stream<Item = Result<axum::body::Bytes, reqwest::Error>> + Unpin + Send + 'static,
    F: Fn(Vec<Value>, String) -> Fut + Clone + Send + 'static,
    Fut: std::future::Future<Output = Result<crate::agent_actions::PendingAction, String>>
        + Send
        + 'static,
{
    use futures::StreamExt;
    futures::stream::unfold(
        (
            stream,
            Vec::<u8>::new(),
            mode,
            on_proposal,
            std::collections::VecDeque::<axum::body::Bytes>::new(),
            false,
            false,
        ),
        |mut state| async move {
            loop {
                if let Some(next) = state.4.pop_front() {
                    return Some((Ok(next), state));
                }
                if state.5 {
                    return None;
                }
                if let Some(frame) = take_frame(&mut state.1) {
                    if frame.event == "proposal" {
                        if state.2 != "agent" {
                            let bytes = error_event(
                                "the pod proposed a change in Ask mode; switch to Agent to let it",
                                409,
                            );
                            return Some((Ok(bytes), state));
                        }
                        if state.6 {
                            let bytes = error_event(
                                "the pod proposed a second change; only the first is checked",
                                422,
                            );
                            return Some((Ok(bytes), state));
                        }
                        state.6 = true;
                        let payload: Value =
                            serde_json::from_str(&frame.data).unwrap_or(Value::Null);
                        let (steps, reason) = proposal_parts(&payload);
                        let check = (state.3.clone())(steps, reason).await;
                        let bytes = match check {
                            Ok(pending) => pending_event(&pending),
                            Err(sentence) => error_event(&sentence, 422),
                        };
                        return Some((Ok(bytes), state));
                    }
                    if !POD_EVENTS.contains(&frame.event.as_str()) {
                        // Only Nova writes `pending` (the checked plan); a pod's own, or any
                        // other name, never reaches the browser.
                        tracing::warn!(event = %frame.event, "agent pod: an event the relay does not pass was dropped");
                        continue;
                    }
                    let bytes = axum::body::Bytes::from(frame.raw);
                    return Some((Ok(bytes), state));
                }
                match state.0.next().await {
                    Some(Ok(chunk)) => {
                        state.1.extend_from_slice(&chunk);
                        normalise_line_ends(&mut state.1);
                    }
                    Some(Err(error)) => {
                        return Some((Err(error), state));
                    }
                    // An unterminated frame at the end is no event (the SSE rule): it is
                    // dropped, never passed on unchecked.
                    None => return None,
                }
            }
        },
    )
}

/// `POST /api/agent-pods/{name}/ask` body: the question, the conversation so far, and
/// the mode, as `/api/ask` takes them.
#[derive(Deserialize, ToSchema)]
pub struct AgentPodAskRequest {
    /// The question, 1 to 2000 characters.
    pub question: String,
    /// The conversation so far, oldest first, at most 10 turns.
    #[serde(default)]
    pub thread: Vec<crate::ask::AskTurn>,
    /// `ask` by default, or `agent`; anything else is a `400`.
    #[serde(default)]
    pub mode: Option<String>,
}

/// The principal a pod proposal is checked as: the browser caller, never the pod.
/// `ask_pod` already gated on this principal, and the pod itself holds no write — so the
/// check closure clones it through rather than synthesizing anything from the pod.
fn proposal_principal(
    principal: Option<Extension<Principal>>,
    who: &crate::auth::Identity,
) -> Principal {
    match principal.as_ref() {
        Some(Extension(caller)) => caller.clone(),
        None => Principal {
            identity: who.clone(),
            via: "session",
            access_token: None,
            client_id: None,
        },
    }
}

/// The caller's own running pod and its door credential, after every gate of a pod request.
struct PodDoor {
    who: crate::auth::Identity,
    token: String,
    endpoint: String,
}

/// Every gate an ask or a job on the caller's own pod checks: the image, the pod's ownership
/// by the caller's subject, Agent mode, the pod's endpoint and `agentWrites`, the `Running`
/// phase and the door credential on its annotation.
async fn pod_door(
    state: &AppState,
    principal: &Option<Extension<Principal>>,
    name: &str,
) -> Result<PodDoor, Fail> {
    let api = agent_pods_api(state)?;
    let who = actor(principal.clone(), state);
    if name != name_for(&who.sub) {
        return Err(not_found());
    }
    // #2879: a managed pod is Agent mode, so both of the administrator's switches apply.
    if !state.may_use_agent(principal.as_ref().map(|Extension(p)| &p.identity)) {
        return Err(Fail::new(
            StatusCode::FORBIDDEN,
            crate::ask::AGENT_GROUPS_REFUSAL,
        ));
    }
    let object = api.get(name).await.map_err(|e| match e {
        kube::Error::Api(er) if er.code == 404 => not_found(),
        other => unavailable(other),
    })?;
    if !owned_by(&object, &who.sub) {
        return Err(not_found());
    }
    // The endpoint the pod reaches through Nova: it may not act until an administrator says so.
    let endpoint_name = object
        .data
        .pointer("/spec/modelEndpoint")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if endpoint_name.is_empty() {
        // The CRD requires the name, so this is a pod written outside it; ask for a restart
        // rather than a kube `get` of the empty name (which would read as an upstream failure).
        return Err(Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "your managed pod names no model endpoint; start it again",
        ));
    }
    let Some(client) = state.kube.clone() else {
        return Err(Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "no cluster connection: Nova cannot read the model endpoint",
        ));
    };
    let endpoint = crate::model_endpoints::endpoints_api(client)
        .get(&endpoint_name)
        .await
        .map_err(unavailable)?;
    if !endpoint.spec.agent_writes {
        return Err(Fail::new(
            StatusCode::FORBIDDEN,
            crate::ask::AGENT_WRITES_REFUSAL,
        ));
    }
    let phase = object
        .data
        .pointer("/status/phase")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string();
    if phase != "Running" {
        return Err(Fail::new(
            StatusCode::CONFLICT,
            format!(
                "your managed pod is {}; start it on the Agent page and ask again",
                if phase.is_empty() {
                    "not started"
                } else {
                    phase.as_str()
                }
            ),
        ));
    }
    // The credential Nova wrote on the resource when it created it; never logged and never part
    // of an error sentence (#2384 hardening).
    let token = object
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(DOOR_TOKEN_ANNOTATION))
        .map(|token| token.trim())
        .filter(|token| !token.is_empty())
        .ok_or_else(|| {
            Fail::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "your managed pod has no door credential yet; start it again",
            )
        })?
        .to_string();
    Ok(PodDoor {
        who,
        token,
        endpoint: endpoint_name,
    })
}

/// `POST /api/agent-pods/{name}/ask`: ask the caller's own managed pod and stream its steps.
#[utoipa::path(
    post,
    operation_id = "agent_pods_ask",
    path = "/api/agent-pods/{name}/ask",
    tag = "internal",
    description = "Ask the caller's own managed agent pod and relay its harness's `text/event-stream`: one `step` event per tool call as it returns, then — in Agent mode only — one `pending` event with the checked plan (`PendingAction`), then one `answer` event with `{\"text\": \"...\"}`, or one `error` event with `{\"error\": \"...\", \"status\": <code>}`. Any other event from the pod is dropped; only Nova writes `pending`. A `proposal` event from the harness in `ask` mode becomes `event: error` with `{\"error\":\"the pod proposed a change in Ask mode; switch to Agent to let it\",\"status\":409}`; in `agent` mode it is checked as the caller and becomes `event: pending`, or `event: error` with `status: 422` when it is not plannable. The body is the question, the conversation so far, and the mode (`ask` by default, or `agent`), as `/api/ask` takes them; the model endpoint is the pod's own. The request carries the pod's own door credential (`Authorization: Bearer`), written on the `AgentPod` when Nova created it. A name that is not the caller's answers `404`; a pod that is not `Running` answers `409`; a pod without a door credential answers `503`; a door that cannot be reached answers `503` with a generic sentence, the detail going to the log; a door that says another question is already running answers `429`. The request carries a five-minute deadline that covers the body read, so an answer that stops mid-stream ends instead of holding the connection for ever. `status.lastUsedAt` is written before the stream starts and refreshed while it runs, so the idle stop does not cut a long answer.",
    params(
        ("name" = String, Path, description = "The pod's name (`name_for` the caller's subject)"),
    ),
    request_body = AgentPodAskRequest,
    responses(
        (status = 200, description = "`step` events as the tools return, then one `answer` event or one `error` event", body = String, content_type = "text/event-stream"),
        (status = 400, description = "The question is empty, too long, or the thread is too long", body = crate::openapi::ErrorResponse),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such pod, or it is not the caller's", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The pod is not running", body = crate::openapi::ErrorResponse),
        (status = 429, description = "Another question is already running in the pod", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, the door cannot be reached, or there is no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn ask(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
    body: ApiJson<AgentPodAskRequest>,
) -> Response {
    match ask_pod(state, principal, &name, body.0).await {
        Ok(response) => response,
        Err(fail) => fail.into_response(),
    }
}

async fn ask_pod(
    state: Arc<AppState>,
    principal: Option<Extension<Principal>>,
    name: &str,
    body: AgentPodAskRequest,
) -> Result<Response, Fail> {
    agent_image(&state)?;
    if body.question.trim().is_empty() || body.question.chars().count() > 2000 {
        return Err(Fail::new(
            StatusCode::BAD_REQUEST,
            "question must be 1 to 2000 characters",
        ));
    }
    if let Some(sentence) = crate::ask::thread_refusal(&body.thread) {
        return Err(Fail::new(StatusCode::BAD_REQUEST, sentence));
    }
    let mode = body.mode.as_deref().unwrap_or("ask");
    if mode != "ask" && mode != "agent" {
        return Err(Fail::new(StatusCode::BAD_REQUEST, "mode is ask or agent"));
    }
    let mode = mode.to_string();
    let PodDoor { who, token, .. } = pod_door(&state, &principal, name).await?;
    heartbeat_pod(&state, principal.clone(), name).await?;
    let mut messages = Vec::new();
    for turn in &body.thread {
        messages.push(json!({"role": "user", "content": turn.question}));
        messages.push(json!({"role": "assistant", "content": turn.answer}));
    }
    messages.push(json!({"role": "user", "content": body.question}));
    let url = format!("{}/v1/ask", door_url(&state, name));
    let upstream = state
        .http
        .post(&url)
        // The deadline covers the whole body read: a stream that stops mid-answer ends here.
        .timeout(ASK_DEADLINE)
        .bearer_auth(&token)
        .json(&json!({"messages": messages, "mode": mode}))
        .send()
        .await
        .map_err(|error| {
            tracing::warn!(agent_pod = %name, %error, "the agent pod's door did not answer");
            Fail::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "your managed pod did not answer; try again",
            )
        })?;
    let status = upstream.status();
    if status == StatusCode::TOO_MANY_REQUESTS {
        return Err(Fail::new(
            StatusCode::TOO_MANY_REQUESTS,
            "another question is already running in your managed pod; try again when it finishes",
        ));
    }
    if !status.is_success() {
        let text = upstream.text().await.unwrap_or_default();
        let sentence: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
        return Err(Fail::new(
            StatusCode::BAD_GATEWAY,
            format!(
                "your managed pod answered HTTP {}: {}",
                status.as_u16(),
                sentence.chars().take(200).collect::<String>()
            ),
        ));
    }
    let (stop, stopped) = tokio::sync::oneshot::channel();
    // The plan is checked as the browser caller, never as the pod: `ask_pod` already gated
    // on that principal, and the pod never holds a write.
    let browser_principal = proposal_principal(principal.clone(), &who);
    let relay_state = Arc::clone(&state);
    let relay_principal = browser_principal.clone();
    let relay_sub = who.sub.clone();
    let on_proposal = move |steps: Vec<Value>, reason: String| {
        let state = Arc::clone(&relay_state);
        let principal = relay_principal.clone();
        let sub = relay_sub.clone();
        async move {
            let Some(pool) = state.db.as_ref() else {
                return Err("Ask needs Nova's database, and this installation has none".to_string());
            };
            crate::agent_actions::create_plan(&state, pool, &sub, &principal, steps, &reason).await
        }
    };
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(axum::http::header::CONTENT_TYPE, "text/event-stream")
        .header(axum::http::header::CACHE_CONTROL, "no-store")
        .body(axum::body::Body::from_stream(GuardedBody {
            inner: Box::pin(relay(upstream.bytes_stream(), mode, on_proposal)),
            stop: Some(stop),
        }))
        .map_err(|e| {
            Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("the answer could not be streamed: {e}"),
            )
        })?;
    // The heartbeat the idle stop counts from was written above, before the question; this task
    // refreshes it while the answer streams and ends when the stream's stop sender is dropped.
    tokio::spawn(keep_alive(
        state,
        principal,
        name.to_string(),
        ASK_HEARTBEAT_EVERY,
        stopped,
    ));
    Ok(response)
}

/// One running pod job's refusal when the person already has one.
const POD_JOB_RUNNING: &str = "you already have a pod job running; wait for it or cancel it";
/// The generic failure a pod job records when its door does not finish the stream.
const POD_JOB_FAILED_ERROR: &str = "your managed pod did not answer; try again";
/// How long the door may stay silent between frames of a pod job.
const POD_JOB_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// `POST /api/agent-pods/{name}/jobs` body: the task to run on the caller's pod.
#[derive(Deserialize, ToSchema)]
pub struct AgentPodJobRequest {
    /// The task, 1 to 2000 characters.
    pub question: String,
}

/// The pod job `POST /api/agent-pods/{name}/jobs` started.
#[derive(Serialize, ToSchema)]
pub struct AgentPodJobStarted {
    /// The job's id: `GET /api/ask/runs/{id}/events` replays it and `/cancel` cancels it.
    pub id: String,
    /// Always `running`.
    pub state: String,
}

/// `POST /api/agent-pods/{name}/jobs`: start one durable Agent job on the caller's own pod.
#[utoipa::path(
    post,
    operation_id = "agent_pods_job_start",
    path = "/api/agent-pods/{name}/jobs",
    tag = "public",
    description = "Starts one durable Agent job on the caller's own managed pod and answers `202` `{\"id\": \"<job id>\", \"state\": \"running\"}`. Nova dispatches the job to the pod's `POST /v1/jobs` with the door credential and stores the stream's `step`, `budget`, `answer` and `error` events in the job, which `GET /api/ask/runs/{id}/events` replays and `POST /api/ask/runs/{id}/cancel` cancels. A person may have one running pod job at a time: a second start is a `409` `you already have a pod job running; wait for it or cancel it`. The question is 1 to 2000 characters. The pod must be the caller's own, `Running`, and name a model endpoint with `agentWrites`; a pod that is not `Running` is a `409`. A stream that ends without a terminal event, a non-200 door answer or a connection failure marks the job `failed` with a generic sentence.",
    params(("name" = String, Path, description = "The pod's name (`name_for` the caller's subject)")),
    request_body = AgentPodJobRequest,
    responses(
        (status = 202, description = "The pod job started", body = AgentPodJobStarted),
        (status = 400, description = "The question is empty or too long", body = crate::openapi::ErrorResponse),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 403, description = "The caller may not use Agent mode, or the pod's endpoint does not allow agent writes", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such pod, or it is not the caller's", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The pod is not running, or the caller already has a pod job running", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Managed agent pods are not configured, there is no database or cluster connection, or the pod has no door credential", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The pod job was not started", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn start_job(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
    Path(name): Path<String>,
    body: ApiJson<AgentPodJobRequest>,
) -> Response {
    match start_pod_job(state, principal, &name, body.0).await {
        Ok(started) => (
            StatusCode::ACCEPTED,
            [(axum::http::header::CACHE_CONTROL, "no-store")],
            Json(started),
        )
            .into_response(),
        Err(fail) => fail.into_response(),
    }
}

async fn start_pod_job(
    state: Arc<AppState>,
    principal: Option<Extension<Principal>>,
    name: &str,
    body: AgentPodJobRequest,
) -> Result<AgentPodJobStarted, Fail> {
    agent_image(&state)?;
    let question = body.question.trim().to_string();
    if question.is_empty() || question.chars().count() > 2000 {
        return Err(Fail::new(
            StatusCode::BAD_REQUEST,
            "question must be 1 to 2000 characters",
        ));
    }
    let Some(pool) = state.db.as_ref() else {
        return Err(Fail::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "Ask needs Nova's database, and this installation has none",
        ));
    };
    let door = pod_door(&state, &principal, name).await?;
    heartbeat_pod(&state, principal.clone(), name).await?;
    let job = match crate::agent_jobs::register_pod_job(
        pool,
        &door.who.sub,
        &question,
        &door.endpoint,
        name,
    )
    .await
    {
        Ok(job) => job,
        Err(crate::agent_jobs::PodJobError::Running) => {
            return Err(Fail::new(StatusCode::CONFLICT, POD_JOB_RUNNING));
        }
        Err(crate::agent_jobs::PodJobError::Db(error)) => {
            tracing::warn!(error = %error, "agent pods: the pod job was not registered");
            return Err(Fail::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the pod job was not started",
            ));
        }
    };
    let job_id = job.id.clone();
    let task_id = job_id.clone();
    let pool = pool.clone();
    let task_state = Arc::clone(&state);
    let pod_name = name.to_string();
    let token = door.token;
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    crate::agent_jobs::spawn_tracked(&job_id, None, async move {
        let _guard = crate::agent_jobs::LiveGuard::new(pool.clone(), task_id.clone());
        let keep = tokio::spawn(keep_alive(
            Arc::clone(&task_state),
            principal,
            pod_name.clone(),
            ASK_HEARTBEAT_EVERY,
            stop_rx,
        ));
        relay_pod_job(&task_state, &pool, &task_id, &pod_name, &token, &question).await;
        drop(stop_tx);
        keep.abort();
    });
    Ok(AgentPodJobStarted {
        id: job_id,
        state: "running".to_string(),
    })
}

/// Marks a pod job failed with the generic sentence; a job that already ended is untouched.
async fn fail_pod_job(pool: &sqlx::PgPool, job_id: &str) {
    let payload = json!({"error": POD_JOB_FAILED_ERROR, "status": 503});
    if let Err(error) = crate::agent_jobs::complete_failed(pool, job_id, payload).await {
        tracing::warn!(error = %error, "agent pod job: the failure was not stored");
    }
}

/// Calls the pod's `/v1/jobs` and writes its SSE stream into the stored job.
async fn relay_pod_job(
    state: &Arc<AppState>,
    pool: &sqlx::PgPool,
    job_id: &str,
    name: &str,
    token: &str,
    question: &str,
) {
    use futures::StreamExt;

    let url = format!("{}/v1/jobs", door_url(state, name));
    let minutes = crate::ask_agent::TaskBudget::pod().max_minutes as u64;
    let total = std::time::Duration::from_secs((minutes + 5) * 60);
    let deadline = tokio::time::Instant::now() + total;
    let response = state
        .http
        .post(&url)
        .timeout(total)
        .bearer_auth(token)
        .json(&json!({
            "jobId": job_id,
            "messages": [{"role": "user", "content": question}],
            "mode": "agent",
        }))
        .send()
        .await;
    let upstream = match response {
        Ok(response) if response.status().is_success() => response,
        Ok(response) => {
            tracing::warn!(
                agent_pod = %name,
                status = response.status().as_u16(),
                "the agent pod's job door refused the job"
            );
            fail_pod_job(pool, job_id).await;
            return;
        }
        Err(error) => {
            tracing::warn!(agent_pod = %name, %error, "the agent pod's job door did not answer");
            fail_pod_job(pool, job_id).await;
            return;
        }
    };
    let mut bytes = upstream.bytes_stream();
    let mut buf: Vec<u8> = Vec::new();
    let mut terminal = false;
    loop {
        while let Some(frame) = take_frame(&mut buf) {
            let event = frame.event.as_str();
            if !matches!(event, "step" | "budget" | "answer" | "error") {
                tracing::warn!(
                    agent_pod = %name,
                    event = %event,
                    "agent pod job: an event the relay does not pass was dropped"
                );
                continue;
            }
            let data: Value = serde_json::from_str(&frame.data).unwrap_or(Value::Null);
            match event {
                "step" => match crate::agent_jobs::record_step(pool, job_id, data).await {
                    Ok(true) => {}
                    Ok(false) => {
                        terminal = true;
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "agent pod job: the step was not stored");
                    }
                },
                "budget" => match crate::agent_jobs::record_budget(pool, job_id, data).await {
                    Ok(true) => {}
                    Ok(false) => {
                        terminal = true;
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, "agent pod job: the budget was not stored");
                    }
                },
                "answer" => {
                    if let Err(error) =
                        crate::agent_jobs::complete_answered(pool, job_id, None, data).await
                    {
                        tracing::warn!(error = %error, "agent pod job: the answer was not stored");
                    }
                    terminal = true;
                    break;
                }
                "error" => {
                    if let Err(error) = crate::agent_jobs::complete_failed(pool, job_id, data).await
                    {
                        tracing::warn!(error = %error, "agent pod job: the failure was not stored");
                    }
                    terminal = true;
                    break;
                }
                _ => unreachable!(),
            }
        }
        if terminal {
            break;
        }
        let now = tokio::time::Instant::now();
        if now >= deadline {
            tracing::warn!(agent_pod = %name, "the agent pod job ran past its deadline");
            fail_pod_job(pool, job_id).await;
            return;
        }
        let wait = POD_JOB_IDLE_TIMEOUT.min(deadline - now);
        match tokio::time::timeout(wait, bytes.next()).await {
            Err(_) => {
                match crate::agent_jobs::has_pending_action(pool, job_id).await {
                    Ok(true) => {
                        // The job is waiting for the person's decision: approval can take up to
                        // `TTL_MINUTES`, longer than the idle timeout.
                        continue;
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(error = %error, "agent pod job: the pending plan was not read");
                    }
                }
                tracing::warn!(agent_pod = %name, "the agent pod job stopped sending events");
                fail_pod_job(pool, job_id).await;
                return;
            }
            Ok(None) => {
                tracing::warn!(agent_pod = %name, "the agent pod job ended without a terminal event");
                fail_pod_job(pool, job_id).await;
                return;
            }
            Ok(Some(Err(error))) => {
                tracing::warn!(agent_pod = %name, %error, "the agent pod job stream failed");
                fail_pod_job(pool, job_id).await;
                return;
            }
            Ok(Some(Ok(chunk))) => {
                buf.extend_from_slice(&chunk);
                normalise_line_ends(&mut buf);
            }
        }
    }
}

/// Refresh `status.lastUsedAt` every `every` while an answer streams (#2944): a long answer is
/// not cut by `idleStopMinutes`. Ends when `stop` is dropped (the client disconnected, the answer
/// ended, or the response was dropped) or when a heartbeat fails.
async fn keep_alive(
    state: Arc<AppState>,
    principal: Option<Extension<Principal>>,
    name: String,
    every: std::time::Duration,
    mut stop: tokio::sync::oneshot::Receiver<()>,
) {
    loop {
        tokio::select! {
            _ = tokio::time::sleep(every) => {
                if heartbeat_pod(&state, principal.clone(), &name).await.is_err() {
                    break;
                }
            }
            _ = &mut stop => break,
        }
    }
}

/// A streamed body that ends the keep-alive task when it is dropped: the `stop` sender lives in
/// the body, so a client that disconnects, an answer that ends and a response that is dropped all
/// close the receiver's channel.
struct GuardedBody<S> {
    inner: std::pin::Pin<Box<S>>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl<S: futures::Stream> futures::Stream for GuardedBody<S> {
    type Item = S::Item;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl<S> Drop for GuardedBody<S> {
    fn drop(&mut self) {
        self.stop.take();
    }
}

#[cfg(test)]
mod tests {
    use axum::http::StatusCode;
    use serde_json::{Value, json};

    use super::*;

    const SUB: &str = "alice@example.org";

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
            pub created: Vec<Value>,
            pub deleted: Vec<String>,
            pub lists: usize,
            /// What the fake `ModelEndpoint` the pods name answers for `spec.agentWrites`
            /// (stardelt/stardelt#2879).
            pub agent_writes: bool,
        }

        pub type Shared = Arc<Mutex<Fake>>;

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

        async fn many(State(state): State<Shared>) -> Json<Value> {
            let mut state = state.lock().unwrap();
            state.lists += 1;
            Json(json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "AgentPodList",
                "items": state.items,
            }))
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
            if let Some(desired) = body.pointer("/spec/modelEndpoint").and_then(Value::as_str) {
                item["spec"]["modelEndpoint"] = json!(desired);
            }
            Ok(Json(item.clone()))
        }

        async fn patch_status(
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
            if let Some(last_used) = body.pointer("/status/lastUsedAt").and_then(Value::as_str) {
                item["status"]["lastUsedAt"] = json!(last_used);
            }
            Ok(Json(item.clone()))
        }

        /// The endpoint a pod names (`spec.modelEndpoint`), with the fake's `agentWrites`.
        async fn endpoint_one(
            State(state): State<Shared>,
            Path((namespace, name)): Path<(String, String)>,
        ) -> Json<Value> {
            let agent_writes = state.lock().unwrap().agent_writes;
            Json(json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "ModelEndpoint",
                "metadata": {"name": name, "namespace": namespace},
                "spec": {
                    "url": "https://llm.internal.example/v1",
                    "model": "qwen3-4b",
                    "purposes": ["ask", "agents"],
                    "agentWrites": agent_writes,
                },
            }))
        }

        async fn create_one(
            State(state): State<Shared>,
            Path(_namespace): Path<String>,
            body: String,
        ) -> Result<(StatusCode, Json<Value>), (StatusCode, Json<Value>)> {
            let object: Value = serde_json::from_str(&body)
                .map_err(|_| failure(StatusCode::BAD_REQUEST, "not json"))?;
            let mut state = state.lock().unwrap();
            if let Some(name) = object.pointer("/metadata/name").and_then(Value::as_str)
                && state
                    .items
                    .iter()
                    .any(|item| item["metadata"]["name"] == name)
            {
                return Err(failure(StatusCode::CONFLICT, "already exists"));
            }
            state.created.push(object.clone());
            state.items.push(object.clone());
            Ok((StatusCode::CREATED, Json(object)))
        }

        async fn delete_one(
            State(state): State<Shared>,
            Path((_namespace, name)): Path<(String, String)>,
        ) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            let mut state = state.lock().unwrap();
            let index = state
                .items
                .iter()
                .position(|item| item["metadata"]["name"] == name)
                .ok_or_else(|| failure(StatusCode::NOT_FOUND, "not found"))?;
            let removed = state.items.remove(index);
            state.deleted.push(name);
            Ok(Json(removed))
        }

        pub async fn start(items: Vec<Value>) -> (kube::Client, Shared) {
            let shared = Arc::new(Mutex::new(Fake {
                items,
                patches: Vec::new(),
                created: Vec::new(),
                deleted: Vec::new(),
                lists: 0,
                agent_writes: true,
            }));
            let app = Router::new()
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/agentpods",
                    get(many).post(create_one),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/agentpods/{name}",
                    get(one).patch(patch_one).delete(delete_one),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/agentpods/{name}/status",
                    axum::routing::patch(patch_status),
                )
                .route(
                    "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/modelendpoints/{name}",
                    get(endpoint_one),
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

    const IMAGE_HEAD: &str = "ghcr.io/stardelt/agent@sha256:";

    fn configured_image() -> String {
        format!("{IMAGE_HEAD}{}", "0".repeat(64))
    }

    /// The door credential on Alice's pod: 48 lower-case hex characters.
    const DOOR_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    /// Alice's pod as the fake API server reports it.
    fn alice_pod(phase: &str, model_endpoint: &str) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "AgentPod",
            "metadata": {
                "name": name_for(SUB),
                "namespace": crate::cluster::namespace(),
                "annotations": {DOOR_TOKEN_ANNOTATION: DOOR_TOKEN},
            },
            "spec": {
                "owner": SUB,
                "groups": ["demo"],
                "image": configured_image(),
                "modelEndpoint": model_endpoint,
                "idleStopMinutes": 60,
            },
            "status": {"phase": phase},
        })
    }

    /// An `AgentPod` under Alice's name whose `spec.owner` is someone else.
    fn foreign_pod(phase: &str) -> Value {
        let mut pod = alice_pod(phase, "default");
        pod["spec"]["owner"] = json!("someone-else");
        pod
    }

    /// The agent-pod routes on a test state, Alice signed in.
    fn router_for(state: std::sync::Arc<crate::AppState>) -> axum::Router {
        router_for_sub(state, SUB)
    }

    /// Alice's principal, as the auth layer hands it to a handler.
    fn principal_for(sub: &str) -> crate::auth::Principal {
        crate::auth::Principal {
            identity: crate::auth::Identity {
                sub: sub.into(),
                display_name: "Alice".into(),
                email: None,
                name: None,
                groups: vec!["demo".into(), "/team-a".into()],
                roles: Vec::new(),
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: None,
            client_id: None,
        }
    }

    /// The agent-pod routes on a test state, the given subject signed in.
    fn router_for_sub(state: std::sync::Arc<crate::AppState>, sub: &str) -> axum::Router {
        router_for_identity(state, principal_for(sub).identity)
    }

    /// The agent-pod routes on a test state, the given identity signed in.
    fn router_for_identity(
        state: std::sync::Arc<crate::AppState>,
        identity: crate::auth::Identity,
    ) -> axum::Router {
        axum::Router::new()
            .route(
                "/agent-pods",
                axum::routing::get(super::list).post(super::create),
            )
            .route("/agent-pods/{name}", axum::routing::delete(super::stop))
            .route(
                "/agent-pods/{name}/heartbeat",
                axum::routing::post(super::heartbeat),
            )
            .route("/agent-pods/{name}/ask", axum::routing::post(super::ask))
            .route(
                "/agent-pods/{name}/jobs",
                axum::routing::post(super::start_job),
            )
            .with_state(state)
            .layer(axum::Extension(crate::auth::Principal {
                identity,
                via: "session",
                access_token: None,
                client_id: None,
            }))
    }

    /// The agent-pod routes on a test state with a fake API server, Alice signed in.
    async fn app_with(items: Vec<Value>, image: Option<&str>) -> (axum::Router, fake_kube::Shared) {
        let (client, shared) = fake_kube::start(items).await;
        let state = crate::router_tests::test_state_with_kube_and_image(client, image);
        (router_for(state), shared)
    }

    /// The agent-pod routes on a test state whose pod's door is `door` (`fake_door`).
    async fn app_with_door(items: Vec<Value>, door: &str) -> (axum::Router, fake_kube::Shared) {
        let (client, shared) = fake_kube::start(items).await;
        let state = crate::router_tests::test_state_with_agent_door(client, door);
        (router_for(state), shared)
    }

    /// An identity with Alice's subject, the given groups and administrator flag.
    fn identity_with(groups: &[&str], is_admin: bool) -> crate::auth::Identity {
        crate::auth::Identity {
            sub: SUB.into(),
            display_name: "Alice".into(),
            email: None,
            name: None,
            groups: groups.iter().map(|group| (*group).to_string()).collect(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin,
        }
    }

    /// Another person's pod in the given phase, named `h00`, `h01`, … (`twenty_active_pods_answer_429`).
    fn other_pod(index: usize, phase: &str) -> Value {
        json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "AgentPod",
            "metadata": {
                "name": format!("h{index:02}"),
                "namespace": crate::cluster::namespace(),
            },
            "spec": {
                "owner": format!("person{index}@example.org"),
                "groups": ["demo"],
                "image": configured_image(),
                "modelEndpoint": "default",
                "idleStopMinutes": 60,
            },
            "status": {"phase": phase},
        })
    }

    /// The agent-pod routes on a test state with a fake API server, the given identity signed in.
    async fn app_for(
        items: Vec<Value>,
        identity: crate::auth::Identity,
    ) -> (axum::Router, fake_kube::Shared) {
        let (client, shared) = fake_kube::start(items).await;
        let state =
            crate::router_tests::test_state_with_kube_and_image(client, Some(&configured_image()));
        (router_for_identity(state, identity), shared)
    }

    async fn call(
        app: axum::Router,
        method: &str,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        use tower::ServiceExt;

        let builder = axum::http::Request::builder().method(method).uri(uri);
        let request = match body {
            Some(body) => builder
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap(),
            None => builder.body(axum::body::Body::empty()).unwrap(),
        };
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let value = serde_json::from_slice(&body).unwrap_or(Value::Null);
        (status, value)
    }

    /// The status, the headers and the raw body: a `text/event-stream` answer is not JSON.
    async fn call_stream(
        app: axum::Router,
        method: &str,
        uri: &str,
        body: Option<Value>,
    ) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
        use tower::ServiceExt;

        let builder = axum::http::Request::builder().method(method).uri(uri);
        let request = match body {
            Some(body) => builder
                .header("content-type", "application/json")
                .body(axum::body::Body::from(body.to_string()))
                .unwrap(),
            None => builder.body(axum::body::Body::empty()).unwrap(),
        };
        let response = app.oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap()
            .to_vec();
        (status, headers, body)
    }

    /// The two events the fake door streams, byte for byte: one `step`, one `answer`.
    const DOOR_STREAM: &str = "event: step\ndata: {\"text\":\"· sql_read {}\"}\n\nevent: answer\ndata: {\"text\":\"two\"}\n\n";

    /// A door that answers one `step` event and one `answer` event, as `stardelt agent serve` does.
    /// It records the `Authorization` header and the JSON body of each request.
    async fn fake_door() -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    ) {
        use axum::{Router, routing::post};
        let seen: std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>> = Default::default();
        let recorder = seen.clone();
        let app = Router::new().route(
            "/{name}/v1/ask",
            post(
                move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let recorder = recorder.clone();
                    async move {
                        let authorization = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        recorder.lock().expect("seen").push((authorization, body));
                        (
                            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                            DOOR_STREAM,
                        )
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/{{name}}"), seen)
    }

    /// A door that answers `429` because another question is running, as `stardelt agent serve`
    /// does for a second question (#2944).
    async fn fake_busy_door() -> String {
        use axum::{Router, routing::post};
        let app = Router::new().route(
            "/{name}/v1/ask",
            post(|| async {
                (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    axum::Json(json!({"error": "busy"})),
                )
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{addr}/{{name}}")
    }

    /// A door that answers the pod job route with the given SSE stream and records the
    /// `Authorization` header and JSON body of each request.
    async fn fake_job_door(
        stream: &'static str,
    ) -> (
        String,
        std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>>,
    ) {
        use axum::{Router, routing::post};
        let seen: std::sync::Arc<std::sync::Mutex<Vec<(String, Value)>>> = Default::default();
        let recorder = seen.clone();
        let app = Router::new().route(
            "/{name}/v1/jobs",
            post(
                move |headers: axum::http::HeaderMap, axum::Json(body): axum::Json<Value>| {
                    let recorder = recorder.clone();
                    async move {
                        let authorization = headers
                            .get(axum::http::header::AUTHORIZATION)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or_default()
                            .to_string();
                        recorder.lock().expect("seen").push((authorization, body));
                        (
                            [(axum::http::header::CONTENT_TYPE, "text/event-stream")],
                            stream,
                        )
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/{{name}}"), seen)
    }

    #[test]
    fn the_name_is_the_persons_hash() {
        let alice = name_for(SUB);
        assert_eq!(alice.len(), 16, "a DNS label of 16 characters");
        assert!(
            alice.chars().all(|c| c.is_ascii_hexdigit()),
            "only ascii hex characters: {alice}"
        );
        assert_ne!(alice, name_for("bob@example.org"));
        assert_eq!(alice, name_for(SUB), "stable across calls");
    }

    #[test]
    fn groups_keep_what_the_schema_accepts() {
        let long = "a".repeat(65);
        let groups = vec![
            "demo".to_string(),
            "/team-a".to_string(),
            String::new(),
            long,
            "demo".to_string(),
            "team.b_1-2".to_string(),
        ];
        assert_eq!(
            groups_for(&groups),
            vec!["demo".to_string(), "team.b_1-2".to_string()]
        );
    }

    #[tokio::test]
    async fn create_writes_an_agent_pod_for_the_caller() {
        let (app, shared) = app_with(Vec::new(), Some(&configured_image())).await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["name"], json!(name_for(SUB)));
        assert_eq!(body["modelEndpoint"], json!("default"));
        assert_eq!(body["idleStopMinutes"], json!(60));

        let state = shared.lock().unwrap();
        assert_eq!(state.created.len(), 1, "one create");
        let spec = &state.created[0]["spec"];
        assert_eq!(spec["owner"], json!(SUB));
        assert_eq!(spec["image"], json!(configured_image()));
        assert_eq!(spec["groups"], json!(["demo"]));
        assert_eq!(spec["idleStopMinutes"], json!(60));
        assert_eq!(spec["modelEndpoint"], json!("default"));
    }

    #[tokio::test]
    async fn create_revives_a_stopped_pod() {
        let (app, shared) = app_with(
            vec![alice_pod("Stopped", "default")],
            Some(&configured_image()),
        )
        .await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["name"], json!(name_for(SUB)));

        let state = shared.lock().unwrap();
        assert_eq!(state.deleted, vec![name_for(SUB)], "the old one is deleted");
        assert_eq!(state.created.len(), 1, "and a fresh one is created");
    }

    #[tokio::test]
    async fn create_patches_the_model_of_a_running_pod() {
        let (app, shared) = app_with(
            vec![alice_pod("Running", "other")],
            Some(&configured_image()),
        )
        .await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["modelEndpoint"], json!("default"));

        let state = shared.lock().unwrap();
        assert!(state.created.is_empty(), "a running pod is not recreated");
        assert_eq!(state.deleted.len(), 0);
        assert_eq!(state.patches.len(), 1, "one merge patch");
        assert_eq!(state.patches[0]["spec"]["modelEndpoint"], json!("default"));
    }

    /// #2945: a person whose token carries only the visitors role cannot start a pod.
    #[tokio::test]
    async fn a_visitor_cannot_start_a_pod() {
        let (app, shared) = app_for(Vec::new(), identity_with(&["visitors"], false)).await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(
            body["error"].as_str().unwrap_or_default().contains("team"),
            "the sentence names a team: {body}"
        );
        let state = shared.lock().unwrap();
        assert_eq!(state.lists, 0, "the gate answers before any API call");
        assert!(state.created.is_empty(), "nothing is created");
    }

    /// #2945: no groups at all is not a team either.
    #[tokio::test]
    async fn a_person_with_no_groups_cannot_start_a_pod() {
        let (app, shared) = app_for(Vec::new(), identity_with(&[], false)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert!(
            shared.lock().unwrap().created.is_empty(),
            "nothing is created"
        );
    }

    /// #2945: dev mode's administrator has no groups and is still allowed.
    #[tokio::test]
    async fn an_administrator_with_no_groups_may_start_a_pod() {
        let (app, shared) = app_for(Vec::new(), identity_with(&[], true)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(shared.lock().unwrap().created.len(), 1, "one create");
    }

    /// #2945: the visitors role alongside a real team does not close the door.
    #[tokio::test]
    async fn a_group_that_is_not_visitors_is_enough() {
        let (app, shared) = app_for(Vec::new(), identity_with(&["visitors", "demo"], false)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(shared.lock().unwrap().created.len(), 1, "one create");
    }

    /// #2945: the platform runs at most `MAX_ACTIVE_AGENT_PODS` (20) active pods at once.
    #[tokio::test]
    async fn twenty_active_pods_answer_429() {
        let items: Vec<Value> = (0..MAX_ACTIVE_AGENT_PODS)
            .map(|index| other_pod(index, "Running"))
            .collect();
        let (app, shared) = app_for(items, identity_with(&["demo"], false)).await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert!(
            body["error"].as_str().unwrap_or_default().contains("20"),
            "the sentence names the cap: {body}"
        );
        let state = shared.lock().unwrap();
        assert!(state.created.is_empty(), "nothing is created");
        assert!(state.deleted.is_empty(), "nothing is deleted");
        assert!(state.patches.is_empty(), "nothing is patched");
    }

    /// #2945: the cap never refuses the caller's own pod — running and up to date it is patched,
    /// stopped it is deleted and created again, even with 20 other active pods.
    #[tokio::test]
    async fn the_callers_own_pod_is_not_refused_by_the_cap() {
        // Alice's own `Running` pod plus 19 others: 20 active, and Alice's is one of them.
        let mut items: Vec<Value> = (0..19).map(|index| other_pod(index, "Running")).collect();
        items.push(alice_pod("Running", "other"));
        let (app, shared) = app_for(items, identity_with(&["demo"], false)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        {
            let state = shared.lock().unwrap();
            assert!(
                state.created.is_empty(),
                "the running pod is not created again"
            );
            assert_eq!(state.patches.len(), 1, "it is brought up to date instead");
        }

        // Alice's own pod is `Stopped` and 20 others are active: the recreate goes through.
        let mut items: Vec<Value> = (0..MAX_ACTIVE_AGENT_PODS)
            .map(|index| other_pod(index, "Running"))
            .collect();
        items.push(alice_pod("Stopped", "default"));
        let (app, shared) = app_for(items, identity_with(&["demo"], false)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        let state = shared.lock().unwrap();
        assert_eq!(
            state.deleted,
            vec![name_for(SUB)],
            "the stopped pod is deleted"
        );
        assert_eq!(state.created.len(), 1, "and created again");
    }

    /// #2945: a stopped pod is not active, so 20 of them leave room for a new one.
    #[tokio::test]
    async fn a_stopped_pod_does_not_fill_the_cap() {
        let items: Vec<Value> = (0..MAX_ACTIVE_AGENT_PODS)
            .map(|index| other_pod(index, "Stopped"))
            .collect();
        let (app, shared) = app_for(items, identity_with(&["demo"], false)).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(shared.lock().unwrap().created.len(), 1, "one create");
    }

    /// #2384 hardening: each create writes a fresh door token on the `AgentPod`, 24 bytes as
    /// lower-case hex, and two people never share one.
    #[tokio::test]
    async fn the_token_is_written_on_create() {
        let (alice, alice_shared) = app_with(Vec::new(), Some(&configured_image())).await;
        let (status, _) = call(
            alice,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let (client, bob_shared) = fake_kube::start(Vec::new()).await;
        let state =
            crate::router_tests::test_state_with_kube_and_image(client, Some(&configured_image()));
        let (status, _) = call(
            router_for_sub(state, "bob@example.org"),
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let token_of = |shared: &fake_kube::Shared| {
            let state = shared.lock().unwrap();
            let token = state.created[0]["metadata"]["annotations"][DOOR_TOKEN_ANNOTATION]
                .as_str()
                .expect("the door token annotation")
                .to_string();
            assert_eq!(token.len(), 48, "24 random bytes as hex");
            assert!(
                token
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
                "lower-case hex: {token}"
            );
            token
        };
        assert_ne!(
            token_of(&alice_shared),
            token_of(&bob_shared),
            "each person's pod gets its own token"
        );
    }

    /// #2384 hardening: a running pod from before this change carries no annotation; patching it
    /// would leave a door that refuses the token, so it is deleted and created again.
    #[tokio::test]
    async fn a_running_pod_without_a_token_is_recreated() {
        let mut pod = alice_pod("Running", "default");
        pod["metadata"]["annotations"] = json!({});
        let (app, shared) = app_with(vec![pod], Some(&configured_image())).await;
        let (status, _) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "default"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let state = shared.lock().unwrap();
        assert_eq!(
            state.deleted,
            vec![name_for(SUB)],
            "the pod without a credential is deleted"
        );
        assert_eq!(state.created.len(), 1, "and created again");
        assert!(
            state.created[0]["metadata"]["annotations"][DOOR_TOKEN_ANNOTATION]
                .as_str()
                .is_some(),
            "the new object carries a fresh token"
        );
    }

    #[tokio::test]
    async fn stop_only_deletes_the_callers_pod() {
        let (app, shared) = app_with(
            vec![alice_pod("Running", "default")],
            Some(&configured_image()),
        )
        .await;
        let (status, body) = call(
            app.clone(),
            "DELETE",
            &format!("/agent-pods/{}", name_for(SUB)),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert_eq!(body, Value::Null, "204 has no body");
        assert_eq!(shared.lock().unwrap().deleted, vec![name_for(SUB)]);

        let (status, _) = call(app, "DELETE", "/agent-pods/somebody-else", None).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            shared.lock().unwrap().deleted,
            vec![name_for(SUB)],
            "somebody else's name deletes nothing"
        );
    }

    #[tokio::test]
    async fn heartbeat_writes_last_used_at() {
        let (app, shared) = app_with(
            vec![alice_pod("Running", "default")],
            Some(&configured_image()),
        )
        .await;
        let (status, _) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/heartbeat", name_for(SUB)),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);

        let state = shared.lock().unwrap();
        assert_eq!(state.patches.len(), 1, "one status patch");
        let last_used = state.patches[0]
            .pointer("/status/lastUsedAt")
            .and_then(Value::as_str)
            .expect("status.lastUsedAt");
        assert!(
            crate::rfc3339::parse_rfc3339(last_used).is_some(),
            "lastUsedAt is RFC 3339: {last_used}"
        );
    }

    #[tokio::test]
    async fn without_an_image_every_route_answers_503() {
        let (app, _shared) = app_with(Vec::new(), None).await;
        let name = name_for(SUB);
        let calls = [
            ("GET", "/agent-pods".to_string(), None),
            (
                "POST",
                "/agent-pods".to_string(),
                Some(json!({"modelEndpoint": "default"})),
            ),
            ("POST", format!("/agent-pods/{name}/heartbeat"), None),
            ("DELETE", format!("/agent-pods/{name}"), None),
        ];
        for (method, uri, body) in calls {
            let (status, answer) = call(app.clone(), method, &uri, body).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{method} {uri}");
            let error = answer["error"].as_str().unwrap_or_default();
            assert_eq!(error, AGENT_PODS_OFF, "{method} {uri}");
        }
    }

    #[tokio::test]
    async fn ask_streams_the_pods_door() {
        let (door, seen) = fake_door().await;
        let (app, shared) = app_with_door(vec![alice_pod("Running", "default")], &door).await;
        let (status, headers, body) = call_stream(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers["content-type"], "text/event-stream");
        assert_eq!(headers["cache-control"], "no-store");
        assert_eq!(body, DOOR_STREAM.as_bytes(), "the door's bytes, unchanged");

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "one request to the door");
        assert_eq!(
            seen[0].0,
            format!("Bearer {DOOR_TOKEN}"),
            "the door gets the credential Nova holds"
        );
        assert_eq!(
            seen[0].1,
            json!({"messages": [{"role": "user", "content": "how many?"}], "mode": "ask"}),
            "the question reaches the harness as one user message in Ask mode",
        );
        drop(seen);

        let state = shared.lock().unwrap();
        assert_eq!(state.patches.len(), 1, "one heartbeat before the stream");
        assert!(
            state.patches[0]
                .pointer("/status/lastUsedAt")
                .and_then(Value::as_str)
                .is_some(),
            "the heartbeat is status.lastUsedAt: {:?}",
            state.patches[0]
        );
    }

    /// #2944: the door refuses a second question with `429`; Nova passes that through, so the
    /// frontend can tell "another question is running" from "the door is broken" (a `502`).
    #[tokio::test]
    async fn ask_passes_the_doors_429_through() {
        let door = fake_busy_door().await;
        let (app, shared) = app_with_door(vec![alice_pod("Running", "default")], &door).await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::TOO_MANY_REQUESTS,
            "the refusal is a 429, not a 502"
        );
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("another question is already running"),
            "the sentence names the running question: {error}"
        );
        assert_eq!(
            shared.lock().unwrap().patches.len(),
            1,
            "the heartbeat before the question is written"
        );
    }

    /// #2944: the heartbeat keeps running while the answer streams, and the task ends as soon as
    /// the stream's stop sender is dropped (no task is left behind).
    #[tokio::test]
    async fn keep_alive_heartbeats_until_the_stream_ends() {
        let (client, shared) = fake_kube::start(vec![alice_pod("Running", "default")]).await;
        let state =
            crate::router_tests::test_state_with_kube_and_image(client, Some(&configured_image()));
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(keep_alive(
            state,
            Some(Extension(principal_for(SUB))),
            name_for(SUB),
            std::time::Duration::from_millis(5),
            stopped,
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            loop {
                if shared.lock().unwrap().patches.len() >= 2 {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("at least two heartbeats arrive while the stream is open");
        drop(stop);
        tokio::time::timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("the task ends when the stop sender is dropped")
            .expect("the keep-alive task did not panic");
        let patches = shared.lock().unwrap().patches.len();
        assert!(patches >= 2, "the count grew while streaming: {patches}");
    }

    /// #2384 hardening: without the credential on the resource there is nothing safe to send, and
    /// the door is not called at all.
    #[tokio::test]
    async fn ask_without_a_token_answers_503() {
        let mut pod = alice_pod("Running", "default");
        pod["metadata"]["annotations"] = json!({});
        let (door, seen) = fake_door().await;
        let (app, shared) = app_with_door(vec![pod], &door).await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("door credential"),
            "the person is told why: {error}"
        );
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
        assert!(
            shared.lock().unwrap().patches.is_empty(),
            "no heartbeat without a credential"
        );
    }

    /// #2946: a door that cannot be reached answers a generic sentence; the URL `reqwest` puts in
    /// its error (the in-cluster Service name and namespace) stays in the log.
    #[tokio::test]
    async fn an_unreachable_door_answers_a_generic_503() {
        let (app, _shared) =
            app_with_door(vec![alice_pod("Running", "default")], "http://127.0.0.1:1").await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let body = body.to_string();
        assert!(
            body.contains("did not answer"),
            "the person is told the pod did not answer: {body}"
        );
        for leaked in ["127.0.0.1", "svc.cluster.local", "http"] {
            assert!(
                !body.contains(leaked),
                "the sentence carries no `{leaked}`: {body}"
            );
        }
    }

    #[tokio::test]
    async fn ask_refuses_a_pod_that_is_not_running() {
        let (door, seen) = fake_door().await;
        let (app, shared) = app_with_door(vec![alice_pod("Stopped", "default")], &door).await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let error = body["error"].as_str().unwrap_or_default();
        assert!(error.contains("Stopped"), "the phase is named: {error}");
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
        assert!(
            shared.lock().unwrap().patches.is_empty(),
            "a stopped pod gets no heartbeat"
        );
    }

    #[tokio::test]
    async fn ask_refuses_a_name_that_is_not_the_callers() {
        let (door, seen) = fake_door().await;
        let (app, _shared) = app_with_door(vec![alice_pod("Running", "default")], &door).await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods/somebody-else/ask",
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("not found"));
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
    }

    /// #2879: a managed pod is Agent mode, so an endpoint that may not act is refused before
    /// the door is called, with the sentence the panel shows.
    #[tokio::test]
    async fn ask_refuses_a_pod_endpoint_that_may_not_act() {
        let (door, seen) = fake_door().await;
        let (app, shared) = app_with_door(vec![alice_pod("Running", "default")], &door).await;
        shared.lock().unwrap().agent_writes = false;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], json!(crate::ask::AGENT_WRITES_REFUSAL));
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
        assert!(
            shared.lock().unwrap().patches.is_empty(),
            "no heartbeat for a refused question"
        );
    }

    /// #2879: when `NOVA_AGENT_WRITE_GROUPS` is set, a caller outside it cannot use a pod.
    #[tokio::test]
    async fn ask_refuses_a_caller_outside_the_named_groups() {
        let (door, seen) = fake_door().await;
        let (client, _shared) = fake_kube::start(vec![alice_pod("Running", "default")]).await;
        let mut state = crate::router_tests::test_state_with_agent_door(client, &door);
        Arc::get_mut(&mut state).unwrap().agent_write_groups = vec!["data-eng".into()];
        let (status, body) = call(
            router_for(state),
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN);
        assert_eq!(body["error"], json!(crate::ask::AGENT_GROUPS_REFUSAL));
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
    }

    #[tokio::test]
    async fn create_refuses_a_foreign_owner_under_the_callers_name() {
        let (app, shared) = app_with(vec![foreign_pod("Running")], Some(&configured_image())).await;
        let (status, body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "other"})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("belongs to someone else"),
            "the sentence names it: {error}"
        );
        let state = shared.lock().unwrap();
        assert!(state.created.is_empty(), "created is empty");
        assert!(state.deleted.is_empty(), "deleted is empty");
        assert!(state.patches.is_empty(), "patches is empty");
    }

    #[tokio::test]
    async fn create_never_deletes_a_stopped_foreign_owner() {
        let (app, shared) = app_with(vec![foreign_pod("Stopped")], Some(&configured_image())).await;
        let (status, _body) = call(
            app,
            "POST",
            "/agent-pods",
            Some(json!({"modelEndpoint": "other"})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        let state = shared.lock().unwrap();
        assert!(state.deleted.is_empty(), "deleted is empty");
        assert!(state.created.is_empty(), "created is empty");
    }

    #[tokio::test]
    async fn ask_answers_404_for_a_foreign_owner() {
        let (door, seen) = fake_door().await;
        let (app, shared) = app_with_door(vec![foreign_pod("Running")], &door).await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(json!({"question": "how many?", "thread": []})),
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], json!("not found"));
        assert!(seen.lock().unwrap().is_empty(), "the door received nothing");
        assert!(
            shared.lock().unwrap().patches.is_empty(),
            "no heartbeat for a foreign pod"
        );
    }

    #[tokio::test]
    async fn stop_answers_404_for_a_foreign_owner() {
        let (app, shared) = app_with(vec![foreign_pod("Running")], Some(&configured_image())).await;
        let (status, _) = call(
            app,
            "DELETE",
            &format!("/agent-pods/{}", name_for(SUB)),
            None,
        )
        .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(
            shared.lock().unwrap().deleted.is_empty(),
            "deleted is empty"
        );
    }

    #[tokio::test]
    async fn list_hides_a_foreign_owner() {
        let (client, _shared) = fake_kube::start(vec![foreign_pod("Running")]).await;
        let state =
            crate::router_tests::test_state_with_kube_and_image(client, Some(&configured_image()));
        let app = router_for(state);
        let (status, body) = call(app, "GET", "/agent-pods", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, json!([]));
    }

    #[test]
    fn the_agent_pod_handle_is_the_crates_kind() {
        let ar = kube::api::ApiResource::erase::<AgentPod>(&());
        assert_eq!(ar.group, "stardelt.io");
        assert_eq!(ar.kind, "AgentPod");
        assert_eq!(ar.plural, "agentpods");
    }

    /// Collect one `relay` stream to its bytes, splitting the input to prove the re-framer
    /// joins chunks at blank lines.
    async fn collect_relay<F, Fut>(chunks: Vec<&str>, mode: &str, on_proposal: F) -> Vec<u8>
    where
        F: Fn(Vec<Value>, String) -> Fut + Clone + Send + 'static,
        Fut: std::future::Future<Output = Result<crate::agent_actions::PendingAction, String>>
            + Send
            + 'static,
    {
        use futures::StreamExt;
        let items: Vec<Result<axum::body::Bytes, reqwest::Error>> = chunks
            .into_iter()
            .map(|chunk| Ok(axum::body::Bytes::from(chunk.to_string())))
            .collect();
        let stream = futures::stream::iter(items);
        let out: Vec<Result<axum::body::Bytes, reqwest::Error>> =
            relay(stream, mode.to_string(), on_proposal).collect().await;
        let mut bytes = Vec::new();
        for item in out {
            bytes.extend_from_slice(&item.expect("relay never errors on Ok input"));
        }
        bytes
    }

    fn never_propose(
        _steps: Vec<Value>,
        _reason: String,
    ) -> futures::future::Ready<Result<crate::agent_actions::PendingAction, String>> {
        futures::future::ready(Err("must not propose".to_string()))
    }

    #[tokio::test]
    async fn a_pending_event_from_the_pod_never_reaches_the_browser() {
        let forged = "event: pending\ndata: {\"id\":\"x\",\"steps\":[]}\n\n";
        let other = "event: usage\ndata: {\"tokens\":1}\n\n";
        let answer = "event: answer\ndata: {\"text\":\"done\"}\n\n";
        let input = format!("{forged}{other}{answer}");
        let bytes = collect_relay(vec![input.as_str()], "agent", never_propose).await;
        assert_eq!(bytes, answer.as_bytes(), "only the answer passes");
    }

    #[tokio::test]
    async fn crlf_frames_are_framed_and_checked_like_lf_frames() {
        let input = "event: pending\r\ndata: {\"id\":\"x\",\"steps\":[]}\r\n\r\nevent: answer\r\ndata: {\"text\":\"done\"}\r\n\r\n";
        // Split inside a CRLF pair: the lone `\r` waits for its `\n`.
        let at = input.find("\r\n\r\n").expect("a frame end") + 1;
        let bytes = collect_relay(vec![&input[..at], &input[at..]], "ask", never_propose).await;
        let text = String::from_utf8(bytes).expect("utf-8");
        assert!(!text.contains("event: pending"), "{text}");
        assert_eq!(text, "event: answer\ndata: {\"text\":\"done\"}\n\n");
    }

    #[tokio::test]
    async fn an_unterminated_frame_at_the_end_is_dropped() {
        let input =
            "event: answer\ndata: {\"text\":\"done\"}\n\nevent: pending\ndata: {\"id\":\"x\"}";
        let bytes = collect_relay(vec![input], "agent", never_propose).await;
        assert_eq!(
            bytes,
            "event: answer\ndata: {\"text\":\"done\"}\n\n".as_bytes()
        );
    }

    #[tokio::test]
    async fn steps_and_the_answer_pass_through_unchanged() {
        let input =
            "event: step\ndata: {\"text\":\"one\"}\n\nevent: answer\ndata: {\"text\":\"two\"}\n\n";
        // Split mid-frame: the re-framer must wait for the blank line, then pass through.
        let chunks = vec![&input[..20], &input[20..35], &input[35..]];
        let bytes = collect_relay(chunks, "ask", never_propose).await;
        assert_eq!(
            bytes,
            input.as_bytes(),
            "step and answer pass through byte for byte"
        );
    }

    #[tokio::test]
    async fn a_proposal_in_ask_mode_becomes_an_error() {
        let proposal = "event: proposal\ndata: {\"steps\":[{\"sql\":\"INSERT INTO t (a) VALUES (1)\"}],\"reason\":\"one row\"}\n\n";
        let answer = "event: answer\ndata: {\"text\":\"done\"}\n\n";
        let input = format!("{proposal}{answer}");
        let chunks = vec![input.as_str()];
        let bytes = collect_relay(chunks, "ask", never_propose).await;
        let text = String::from_utf8(bytes).expect("relay emits UTF-8");
        assert!(
            text.contains("event: error"),
            "a proposal in Ask mode becomes an error: {text}"
        );
        assert!(
            text.contains("\"status\":409"),
            "the error carries status 409: {text}"
        );
        assert!(
            text.contains("switch to Agent"),
            "the sentence names the Agent mode: {text}"
        );
        assert!(
            text.contains("event: answer"),
            "the answer after the refused proposal still streams: {text}"
        );
        assert!(
            !text.contains("event: pending"),
            "no pending event in Ask mode: {text}"
        );
    }

    #[tokio::test]
    async fn a_proposal_in_agent_mode_is_checked_as_the_person_and_becomes_pending() {
        // The browser caller's subject: the closure below proves `relay` hands the parsed
        // steps and reason to the check that runs as this person, never as the pod.
        let browser_sub = SUB.to_string();
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::<(Vec<Value>, String)>::new()));
        let recorder = seen.clone();
        let on_proposal = move |steps: Vec<Value>, reason: String| {
            let recorder = recorder.clone();
            let browser_sub = browser_sub.clone();
            async move {
                // `ask_pod` captures the browser caller's `sub` here; a pod identity
                // (`via: agent`) never reaches `create_plan`.
                assert_eq!(browser_sub, SUB, "the check runs as the browser caller");
                assert_ne!(browser_sub, "pod", "never as a pod identity");
                recorder
                    .lock()
                    .expect("seen")
                    .push((steps.clone(), reason.clone()));
                Ok(crate::agent_actions::PendingAction {
                    id: "00000000-0000-4000-8000-000000000001".to_string(),
                    statement: "INSERT INTO t (a) VALUES (1)".to_string(),
                    reason,
                    expires_at: "2030-01-01T00:00:00Z".to_string(),
                    steps: vec![crate::agent_actions::PlanStep {
                        kind: "sql".to_string(),
                        sql: Some("INSERT INTO t (a) VALUES (1)".to_string()),
                        tool: None,
                        arguments: None,
                        class: "data".to_string(),
                        target: Some("t".to_string()),
                        object: None,
                        arguments_sha256: "aaa".to_string(),
                    }],
                })
            }
        };
        let proposal = "event: proposal\ndata: {\"steps\":[{\"sql\":\"INSERT INTO t (a) VALUES (1)\"}],\"reason\":\"one row\"}\n\n";
        let bytes = collect_relay(vec![proposal], "agent", on_proposal).await;
        let text = String::from_utf8(bytes).expect("relay emits UTF-8");
        assert!(
            text.contains("event: pending"),
            "a checked proposal becomes pending: {text}"
        );
        assert!(
            text.contains("00000000-0000-4000-8000-000000000001"),
            "the pending event carries the plan id: {text}"
        );
        assert!(
            !text.contains("event: error"),
            "a plannable proposal is no error: {text}"
        );
        let seen = seen.lock().expect("seen");
        assert_eq!(seen.len(), 1, "the proposal is checked once");
        assert_eq!(
            seen[0].0,
            vec![json!({"sql": "INSERT INTO t (a) VALUES (1)"})],
            "the steps reach the check as parsed JSON"
        );
        assert_eq!(seen[0].1, "one row", "the reason reaches the check");
    }

    #[tokio::test]
    async fn an_unplannable_proposal_in_agent_mode_becomes_a_422() {
        let on_proposal = |_steps: Vec<Value>, _reason: String| async move {
            Err("a plan holds 1 to 5 steps".to_string())
        };
        let proposal = "event: proposal\ndata: {\"steps\":[],\"reason\":\"empty\"}\n\n";
        let bytes = collect_relay(vec![proposal], "agent", on_proposal).await;
        let text = String::from_utf8(bytes).expect("relay emits UTF-8");
        assert!(
            text.contains("event: error"),
            "an unplannable proposal becomes an error: {text}"
        );
        assert!(
            text.contains("\"status\":422"),
            "the error carries status 422: {text}"
        );
        assert!(
            text.contains("a plan holds 1 to 5 steps"),
            "the sentence is the check's own: {text}"
        );
    }

    #[tokio::test]
    async fn a_second_proposal_in_agent_mode_is_a_422() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let checks = std::sync::Arc::new(AtomicUsize::new(0));
        let recorder = checks.clone();
        let on_proposal = move |_steps: Vec<Value>, reason: String| {
            let recorder = recorder.clone();
            async move {
                recorder.fetch_add(1, Ordering::SeqCst);
                Ok(crate::agent_actions::PendingAction {
                    id: "00000000-0000-4000-8000-000000000001".to_string(),
                    statement: "INSERT INTO t (a) VALUES (1)".to_string(),
                    reason,
                    expires_at: "2030-01-01T00:00:00Z".to_string(),
                    steps: vec![crate::agent_actions::PlanStep {
                        kind: "sql".to_string(),
                        sql: Some("INSERT INTO t (a) VALUES (1)".to_string()),
                        tool: None,
                        arguments: None,
                        class: "data".to_string(),
                        target: Some("t".to_string()),
                        object: None,
                        arguments_sha256: "aaa".to_string(),
                    }],
                })
            }
        };
        let proposal = "event: proposal\ndata: {\"steps\":[{\"sql\":\"INSERT INTO t (a) VALUES (1)\"}],\"reason\":\"one row\"}\n\n";
        let input = format!("{proposal}{proposal}");
        let bytes = collect_relay(vec![input.as_str()], "agent", on_proposal).await;
        let text = String::from_utf8(bytes).expect("relay emits UTF-8");
        assert_eq!(
            text.matches("event: pending").count(),
            1,
            "one question carries at most one pending event: {text}"
        );
        assert!(
            text.contains("the pod proposed a second change; only the first is checked"),
            "the second proposal names the single-plan rule: {text}"
        );
        assert!(
            text.contains("\"status\":422"),
            "the second proposal carries status 422: {text}"
        );
        assert_eq!(
            checks.load(Ordering::SeqCst),
            1,
            "the check runs once, for the first proposal"
        );
    }

    #[test]
    fn the_proposal_check_keeps_the_browser_callers_principal() {
        let caller = Principal {
            identity: identity_with(&["demo"], false),
            via: "session",
            access_token: None,
            client_id: None,
        };
        let kept = proposal_principal(Some(Extension(caller)), &identity_with(&["demo"], false));
        assert_eq!(kept.identity.sub, SUB, "the check runs as the caller");
        assert_eq!(kept.via, "session", "the caller's own channel is kept");
        assert_ne!(kept.via, "agent", "a pod channel never reaches the check");
    }

    #[test]
    fn the_proposal_check_without_a_session_falls_back_to_the_caller() {
        let who = identity_with(&["demo"], false);
        let fallback = proposal_principal(None, &who);
        assert_eq!(fallback.identity.sub, SUB, "dev mode checks as the caller");
        assert_eq!(
            fallback.via, "session",
            "the fallback is a session, never a pod"
        );
    }

    #[tokio::test]
    async fn ask_refuses_an_over_long_thread_answer() {
        let (door, seen) = fake_door().await;
        let (app, _shared) = app_with_door(vec![alice_pod("Running", "default")], &door).await;
        let (status, body) = call(
            app,
            "POST",
            &format!("/agent-pods/{}/ask", name_for(SUB)),
            Some(
                json!({"question": "how many?", "thread": [{"question": "q", "answer": "x".repeat(8_001)}]}),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let error = body["error"].as_str().unwrap_or_default();
        assert!(
            error.contains("each thread answer must be 1 to 8000 characters"),
            "the sentence is `/api/ask`'s own: {error}"
        );
        assert!(
            seen.lock().unwrap().is_empty(),
            "the door is never reached with an unvalidated thread"
        );
    }
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_pod_job_start_relays_step_budget_and_answer_into_the_job() {
        use crate::db::test_support::migrated_pool;
        let pool = migrated_pool().await;
        let stream = "event: step\ndata: {\"text\":\"· sql_read {}\"}\n\n\
event: budget\ndata: {\"kind\":\"toolCalls\",\"limit\":120,\"spent\":1}\n\n\
event: answer\ndata: {\"text\":\"two\"}\n\n";
        let (door, seen) = fake_job_door(stream).await;
        let (client, shared) = fake_kube::start(vec![alice_pod("Running", "default")]).await;
        let mut state = crate::router_tests::test_state_with_agent_door(client, &door);
        Arc::get_mut(&mut state).expect("a fresh state").db = Some(pool.clone());
        let (status, body) = call(
            router_for(Arc::clone(&state)),
            "POST",
            &format!("/agent-pods/{}/jobs", name_for(SUB)),
            Some(json!({"question": "how many?"})),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let job_id = body["id"].as_str().expect("job id").to_string();
        assert_eq!(body["state"], json!("running"));

        let mut state_now = String::new();
        for _ in 0..200 {
            state_now = sqlx::query_scalar("SELECT state FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            if state_now != "running" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(state_now, "answered");
        let events: Vec<(String, Value)> = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq",
        )
        .bind(&job_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            events
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            vec!["step", "budget", "answer"]
        );
        assert_eq!(events[0].1, json!({"text": "· sql_read {}"}));
        assert_eq!(
            events[1].1,
            json!({"kind": "toolCalls", "limit": 120, "spent": 1})
        );
        assert_eq!(events[2].1, json!({"text": "two"}));

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1, "one request to the door's job route");
        assert_eq!(seen[0].0, format!("Bearer {DOOR_TOKEN}"));
        assert_eq!(
            seen[0].1,
            json!({
                "jobId": job_id,
                "messages": [{"role": "user", "content": "how many?"}],
                "mode": "agent",
            })
        );
        drop(seen);
        let state = shared.lock().unwrap();
        assert!(
            state
                .patches
                .iter()
                .any(|patch| patch.pointer("/status/lastUsedAt").is_some()),
            "the pod heartbeat is refreshed: {:?}",
            state.patches
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_pod_job_stream_without_a_terminal_event_is_marked_failed() {
        use crate::db::test_support::migrated_pool;
        let pool = migrated_pool().await;
        let (door, _seen) =
            fake_job_door("event: step\ndata: {\"text\":\"still working\"}\n\n").await;
        let (client, _shared) = fake_kube::start(vec![alice_pod("Running", "default")]).await;
        let mut state = crate::router_tests::test_state_with_agent_door(client, &door);
        Arc::get_mut(&mut state).expect("a fresh state").db = Some(pool.clone());
        let (status, body) = call(
            router_for(Arc::clone(&state)),
            "POST",
            &format!("/agent-pods/{}/jobs", name_for(SUB)),
            Some(json!({"question": "how many?"})),
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let job_id = body["id"].as_str().expect("job id").to_string();

        let mut state_now = String::new();
        for _ in 0..200 {
            state_now = sqlx::query_scalar("SELECT state FROM agent_job WHERE id = $1::uuid")
                .bind(&job_id)
                .fetch_one(&pool)
                .await
                .unwrap();
            if state_now != "running" {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(state_now, "failed");
        let events: Vec<(String, Value)> = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq",
        )
        .bind(&job_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            events
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            vec!["step", "error"]
        );
        assert_eq!(
            events[1].1,
            json!({"error": POD_JOB_FAILED_ERROR, "status": 503})
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_second_running_pod_job_is_refused_409() {
        use crate::db::test_support::migrated_pool;
        let pool = migrated_pool().await;
        crate::agent_jobs::register_pod_job(&pool, SUB, "first", "default", &name_for(SUB))
            .await
            .expect("the first pod job registers");
        let (door, seen) = fake_job_door("event: answer\ndata: {\"text\":\"never\"}\n\n").await;
        let (client, _shared) = fake_kube::start(vec![alice_pod("Running", "default")]).await;
        let state = crate::router_tests::test_state_with_agent_door(client, &door);
        let mut state = state;
        Arc::get_mut(&mut state).expect("a fresh state").db = Some(pool.clone());
        let (status, body) = call(
            router_for(state),
            "POST",
            &format!("/agent-pods/{}/jobs", name_for(SUB)),
            Some(json!({"question": "second"})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["error"], json!(POD_JOB_RUNNING));
        assert!(seen.lock().unwrap().is_empty(), "the door is never called");
    }
}
