//! The volumes a person may use (stardelt/stardelt#2768, the first slice of
//! stardelt/stardelt#92; design note `design/volumes.md`).
//!
//! `GET /api/volumes` answers the `Volume` resources of the platform namespace that the
//! caller may use, sorted by name, each with the caller's own verbs.
//!
//! - **Administrators see every volume.** Everyone else sees a volume only when one of its
//!   `spec.grants` names one of their groups. `verbs` is what the *person* may do, so an
//!   administrator outside the grants sees the volume with an empty list — the page that
//!   changes grants is a later slice (#93).
//! - **Nothing here reads the object store** and no answer carries a storage path: this slice
//!   is the caller's list and verbs. Files, listing, presign and move come next.
//! - **Unset cluster connection is 503**; a cluster that refuses or fails is 502 `the cluster
//!   did not answer` (rule U12), never a 500 and never an empty list that would read as
//!   "no volumes exist".

use std::sync::Arc;

use axum::{
    Extension, Json,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use kube::api::{Api, ApiResource, DynamicObject, GroupVersionKind, ListParams};
use serde::Serialize;
use serde_json::{Value, json};
use utoipa::ToSchema;

use crate::AppState;
use crate::auth::{Identity, Principal};
use crate::error::Fail;

/// One volume as the caller sees it.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct VolumeView {
    /// The resource's name.
    pub name: String,
    /// The catalog (`Lakehouse`) whose owner group this volume inherits.
    pub catalog: String,
    /// `data` or `libraries`.
    pub purpose: String,
    /// The caller's verbs on it, in `read`, `write`, `manage` order; empty for an administrator
    /// who is in none of its grants.
    pub verbs: Vec<String>,
}

/// The caller's verbs on one volume: every verb of every grant that names one of `groups`,
/// in the order the page shows them (`read`, `write`, `manage`).
fn granted_verbs(groups: &[String], grants: &[Value]) -> Vec<String> {
    let mut held = [false; 3];
    for grant in grants {
        let Some(group) = grant.get("group").and_then(Value::as_str) else {
            continue;
        };
        if !groups.iter().any(|own| own == group) {
            continue;
        }
        for verb in grant
            .get("verbs")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            match verb.as_str() {
                Some("read") => held[0] = true,
                Some("write") => held[1] = true,
                Some("manage") => held[2] = true,
                _ => {}
            }
        }
    }
    ["read", "write", "manage"]
        .into_iter()
        .zip(held)
        .filter(|(_, on)| *on)
        .map(|(verb, _)| verb.to_string())
        .collect()
}

/// The volumes `identity` may see: an administrator sees every volume; everyone else sees the
/// volumes whose `spec.grants` name one of their groups. `verbs` is what the *person* may do,
/// so an administrator outside the grants sees the volume with an empty list (the page that
/// changes grants is a later slice).
fn visible_volumes(identity: &Identity, documents: Vec<Value>) -> Vec<VolumeView> {
    let groups = &identity.groups;
    let mut rows: Vec<VolumeView> = documents
        .into_iter()
        .filter_map(|doc| {
            let name = doc.get("metadata")?.get("name")?.as_str()?.to_string();
            let spec = doc.get("spec")?.as_object()?;
            let grants = spec
                .get("grants")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default();
            let verbs = granted_verbs(groups, &grants);
            if !identity.is_admin && verbs.is_empty() {
                return None;
            }
            Some(VolumeView {
                name,
                catalog: spec
                    .get("catalog")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
                purpose: spec
                    .get("purpose")
                    .and_then(Value::as_str)
                    .unwrap_or("data")
                    .to_string(),
                verbs,
            })
        })
        .collect();
    rows.sort_by(|a, b| a.name.cmp(&b.name));
    rows
}

/// `GET /api/volumes`: the volumes the signed-in person may use, sorted by name.
#[utoipa::path(
    get,
    operation_id = "volumes_list",
    path = "/api/volumes",
    tag = "public",
    description = "The `Volume` resources of the platform namespace that the caller may use, sorted by name, each with the caller's own verbs. An administrator sees every volume; everyone else sees a volume only when one of its `spec.grants` names one of their groups. The list never reads the object store and never carries a storage path. Unset cluster connection is 503.",
    responses(
        (status = 200, description = "The volumes the caller may use", body = [VolumeView]),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The cluster did not answer", body = crate::openapi::ErrorResponse),
        (status = 503, description = "Nova has no cluster connection", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    principal: Option<Extension<Principal>>,
) -> Response {
    let identity = crate::auth::caller_identity(&state.dev_user, principal.as_ref().map(|e| &e.0));
    let Some(client) = state.kube.clone() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "no cluster connection: Nova cannot list volumes here" })),
        )
            .into_response();
    };
    // `Volume` is not in stardelt-crds yet (#1628 S4); this is the only copy of the name.
    let api: Api<DynamicObject> = Api::namespaced_with(
        client,
        &crate::cluster::namespace(),
        &ApiResource::from_gvk(&GroupVersionKind::gvk("stardelt.io", "v1alpha1", "Volume")),
    );
    match api.list(&ListParams::default()).await {
        Ok(list) => {
            let documents = list
                .items
                .into_iter()
                .filter_map(|item| serde_json::to_value(item).ok())
                .collect();
            Json(visible_volumes(&identity, documents)).into_response()
        }
        Err(error) => {
            // The detail names the API server (and sometimes the ServiceAccount), so it stays
            // in the log; the answer is the generic sentence the other routes use.
            tracing::warn!(error = %error, "volume list failed");
            Fail::new(StatusCode::BAD_GATEWAY, "the cluster did not answer").into_response()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use axum::body::to_bytes;

    /// A signed-in person who is not an administrator, with `groups`.
    fn person(groups: &[&str]) -> Identity {
        Identity {
            sub: "person".to_string(),
            display_name: "person".to_string(),
            email: None,
            name: None,
            groups: groups.iter().map(|group| group.to_string()).collect(),
            roles: Vec::new(),
            groups_overage: false,
            is_admin: false,
        }
    }

    /// One `Volume` document as the API server returns it.
    fn document(name: &str, purpose: &str, grants: Value) -> Value {
        json!({
            "metadata": { "name": name, "namespace": "stardelt" },
            "spec": { "catalog": "analytics", "purpose": purpose, "storage": { "managed": {} }, "grants": grants },
        })
    }

    #[test]
    fn a_granted_group_sees_the_volume_with_its_verbs_in_order() {
        let doc = document(
            "raw",
            "data",
            json!([{ "group": "analytics", "verbs": ["manage", "read"] }]),
        );
        let rows = visible_volumes(&person(&["analytics"]), vec![doc]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, "raw");
        assert_eq!(rows[0].catalog, "analytics");
        assert_eq!(rows[0].purpose, "data");
        assert_eq!(
            rows[0].verbs,
            vec!["read".to_string(), "manage".to_string()]
        );
    }

    #[test]
    fn a_person_in_no_granted_group_sees_nothing() {
        let doc = document(
            "raw",
            "data",
            json!([{ "group": "analytics", "verbs": ["read"] }]),
        );
        assert!(visible_volumes(&person(&["other"]), vec![doc]).is_empty());
    }

    #[test]
    fn an_administrator_outside_the_grants_sees_the_volume_with_no_verbs() {
        let doc = document(
            "raw",
            "data",
            json!([{ "group": "analytics", "verbs": ["read", "write", "manage"] }]),
        );
        let rows = visible_volumes(&Identity::dev_admin("dev"), vec![doc]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, "raw");
        assert!(rows[0].verbs.is_empty());
    }

    #[test]
    fn two_grants_to_the_callers_groups_union_the_verbs_without_duplicates() {
        let doc = document(
            "raw",
            "data",
            json!([
                { "group": "analytics", "verbs": ["read"] },
                { "group": "data", "verbs": ["read", "write"] },
            ]),
        );
        let rows = visible_volumes(&person(&["analytics", "data"]), vec![doc]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].verbs, vec!["read".to_string(), "write".to_string()]);
    }

    #[test]
    fn documents_without_a_spec_or_name_are_skipped_and_libraries_keep_their_purpose() {
        let libraries = document(
            "wheels",
            "libraries",
            json!([{ "group": "analytics", "verbs": ["read", "manage"] }]),
        );
        let no_spec = json!({ "metadata": { "name": "no-spec" } });
        let no_name = json!({ "spec": { "catalog": "analytics", "grants": [] } });
        let rows = visible_volumes(&person(&["analytics"]), vec![libraries, no_spec, no_name]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].name, "wheels");
        assert_eq!(rows[0].purpose, "libraries");
    }

    /// An API server that fails the `Volume` list with its own words (the namespace and the
    /// ServiceAccount), so the answer to the browser can be pinned to the generic sentence.
    /// Only the list route exists: the handler asks the API server for nothing else.
    mod fake_kube {
        use axum::{Json, Router, http::StatusCode, routing::get};
        use serde_json::{Value, json};

        fn failure(code: StatusCode, message: &str) -> (StatusCode, Json<Value>) {
            (
                code,
                Json(json!({
                    "kind": "Status",
                    "apiVersion": "v1",
                    "status": "Failure",
                    "message": message,
                    "reason": "Forbidden",
                    "code": code.as_u16()
                })),
            )
        }

        async fn list() -> Result<Json<Value>, (StatusCode, Json<Value>)> {
            Err(failure(
                StatusCode::FORBIDDEN,
                "volumes.stardelt.io is forbidden: User \"system:serviceaccount:stardelt:nova\" cannot list resource \"volumes\"",
            ))
        }

        /// A client whose every `Volume` list answers `403` with that message.
        pub async fn start() -> kube::Client {
            let app = Router::new().route(
                "/apis/stardelt.io/v1alpha1/namespaces/{namespace}/volumes",
                get(list),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                axum::serve(listener, app).await.unwrap();
            });
            let url = format!("http://{addr}").parse().unwrap();
            kube::Client::try_from(kube::Config::new(url)).expect("a client for the fake API")
        }
    }

    #[tokio::test]
    async fn cluster_failure_is_502_without_the_api_servers_words() {
        let client = fake_kube::start().await;
        let state = crate::router_tests::test_state_with_kube(client);
        let response = list(State(state), None).await;
        assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body = String::from_utf8_lossy(&body);
        assert!(body.contains("the cluster did not answer"), "{body}");
        assert!(!body.contains("forbidden"), "{body}");
        assert!(!body.contains("system:serviceaccount"), "{body}");
        assert!(!body.contains("stardelt"), "{body}");
    }

    #[tokio::test]
    async fn dev_mode_without_a_cluster_answers_503_not_401() {
        let state = crate::router_tests::test_state();
        let response = list(State(state), None).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    }
}
