use super::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// The owner reference the reconcile stamps on the platform's bare workloads.
fn owner() -> OwnerReference {
    OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "PlatformInstance".into(),
        name: "cluster".into(),
        uid: "6f1c2e8a-0000-4000-8000-000000000001".into(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

fn contract_with_cidrs(value: &str) -> ConfigMap {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "stardelt-identity", "namespace": "data" },
        "data": { "tokenEndpointCidrs": value }
    }))
    .expect("a ConfigMap")
}

#[test]
fn the_chart_exposes_every_image_override_environment_variable() {
    let template = include_str!("../../../chart/templates/operator.yaml");
    for env in [
        NOVA_IMAGE_OVERRIDE_ENV,
        crate::airflow::IMAGE_OVERRIDE_ENV,
        crate::maintenance::IMAGE_OVERRIDE_ENV,
    ] {
        assert!(
            template.contains(env),
            "chart/templates/operator.yaml must render {env}"
        );
    }
}

#[test]
fn image_overrides_accept_only_digest_pinned_references_of_the_expected_repository() {
    let env = NOVA_IMAGE_OVERRIDE_ENV;
    let pinned = "ghcr.io/stardelt/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    assert_eq!(
        image_with_override(env, None, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
        NOVA_IMAGE
    );
    assert_eq!(
        image_with_override(env, Some(pinned), NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
        pinned
    );
    assert_eq!(
        image_override_with(env, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY, |_| Some(
            pinned.to_string()
        )),
        pinned
    );
    assert_eq!(
        image_override_with(env, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY, |_| None),
        NOVA_IMAGE
    );
    for rejected in [
        "ghcr.io/stardelt/nova:latest",
        "ghcr.io/stardelt/nova:dev",
        "ghcr.io/stardelt/nova@sha256:1111",
        "ghcr.io/stardelt/nova:dev@sha256:111111111111111111111111111111111111111111111111111111111111111g",
        "ghcr.io/stardelt/nova:dev@sha256:11111111111111111111111111111111111111111111111111111111111111111",
        "docker.io/attacker/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "ghcr.io/stardelt/nova-evil:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "ghcr.io/stardelt/nova:dev:x@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "ghcr.io/stardelt/nova://evil@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        "ghcr.io/stardelt/nova:-bad@sha256:1111111111111111111111111111111111111111111111111111111111111111",
    ] {
        assert_eq!(
            image_with_override(env, Some(rejected), NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
            NOVA_IMAGE,
            "{rejected} must be rejected"
        );
    }
    assert!(digest_pinned(NOVA_IMAGE));
}

#[test]
fn the_contract_cidrs_are_split_trimmed_and_validated() {
    assert_eq!(
        token_endpoint_cidrs(Some(&contract_with_cidrs(
            " 10.20.0.0/16 , 192.168.5.10/32 "
        ))),
        Ok(vec![
            "10.20.0.0/16".to_string(),
            "192.168.5.10/32".to_string()
        ])
    );
    assert_eq!(token_endpoint_cidrs(None), Ok(Vec::new()));
    let absent: ConfigMap = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": "stardelt-identity", "namespace": "data" },
        "data": {}
    }))
    .expect("a ConfigMap");
    assert_eq!(token_endpoint_cidrs(Some(&absent)), Ok(Vec::new()));
    for cidr in ["0.0.0.0/0", "169.254.169.254/32", "fd00::/8"] {
        let error =
            token_endpoint_cidrs(Some(&contract_with_cidrs(cidr))).expect_err("an invalid CIDR");
        assert!(
            error.contains("not a private IPv4 range"),
            "{cidr}: {error}"
        );
    }
    let nine = (0..9)
        .map(|i| format!("10.{i}.0.0/16"))
        .collect::<Vec<_>>()
        .join(",");
    let error = token_endpoint_cidrs(Some(&contract_with_cidrs(&nine))).expect_err("nine entries");
    assert!(error.contains("at most 8"), "{error}");
}

#[tokio::test]
async fn the_pipeline_egress_reads_the_contract_cidrs() {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let (status, document) = if method == "GET"
                && path.ends_with("/configmaps/stardelt-identity")
            {
                (
                        200,
                        r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"tokenEndpointCidrs":"10.20.0.0/16"}}"#.to_string(),
                    )
            } else if method == "PATCH" {
                (200, body)
            } else {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    let status = ensure_pipeline_notebook_egress(
        &context(kube::Client::new(service, "data")),
        &lakehouse(),
        "data",
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    let requests = requests.lock().expect("requests poisoned");
    let (_, _, body) = requests
        .iter()
        .find(|(method, _, _)| method == "PATCH")
        .expect("a PATCH");
    let policy: serde_json::Value = serde_json::from_str(body).expect("policy JSON");
    let rules = policy["spec"]["egress"].as_array().expect("egress rules");
    assert_eq!(rules.len(), 7);
    assert_eq!(rules[6]["to"][0]["ipBlock"]["cidr"], "10.20.0.0/16");
    assert_eq!(rules[6]["ports"][0]["protocol"], "TCP");
    assert_eq!(rules[6]["ports"][0]["port"], 443);
}

#[test]
fn the_catalog_principal_is_a_platform_client_owned_by_admins() {
    let sp = catalog_principal("catalog-operator", "data");
    assert_eq!(sp.metadata.name.as_deref(), Some("catalog-operator"));
    assert_eq!(sp.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(sp.spec.owner_group, "stardelt-admins");
    assert_eq!(sp.spec.purpose, PrincipalPurpose::Catalog);
    assert_eq!(sp.spec.audiences, vec![PrincipalAudience::Lakekeeper]);
    assert!(sp.spec.existing_secret_ref.is_none());
    assert_eq!(
        crate::crd::principal_client_id("catalog-operator"),
        "sp-catalog-operator"
    );
}

#[test]
fn only_endpoints_with_a_key_ref_are_projected() {
    let keyed: ModelEndpoint = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1",
        "kind": "ModelEndpoint",
        "metadata": { "name": "default", "namespace": "data" },
        "spec": {
            "url": "https://llm.example/v1",
            "model": "gpt-x",
            "keyRef": { "name": "llm-key", "key": "api-key" }
        }
    }))
    .expect("keyed endpoint");
    let keyless: ModelEndpoint = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1",
        "kind": "ModelEndpoint",
        "metadata": { "name": "local", "namespace": "data" },
        "spec": { "url": "http://llm.data.svc:8000/v1", "model": "local-model" }
    }))
    .expect("keyless endpoint");
    let keys = model_keys_from(&[keyed, keyless]);
    assert_eq!(
        keys,
        vec![nova::ModelKey {
            endpoint: "default".into(),
            connection: "llm-key".into(),
            key: "api-key".into(),
        }]
    );
}

#[test]
fn only_usable_external_volumes_connection_keys_are_projected() {
    let volume = |name: &str, connection: &str, catalog: &str| -> Volume {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Volume",
            "metadata": { "name": name, "namespace": "data" },
            "spec": {
                "catalog": catalog,
                "storage": { "external": { "connection": connection } },
                "grants": []
            }
        }))
        .expect("volume")
    };
    let managed: Volume = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Volume",
        "metadata": { "name": "managed", "namespace": "data" },
        "spec": { "catalog": "analytics", "storage": { "managed": {} }, "grants": [] }
    }))
    .expect("managed volume");
    let catalog = |name: &str, owner: &str| -> Catalog {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": name, "namespace": "data" },
            "spec": { "lakehouseRef": { "name": "main" }, "owner": owner }
        }))
        .expect("catalog")
    };
    let connection =
        |name: &str, kind: &str, scope: &str, owner: Option<&str>, usable: &[&str]| -> Connection {
            let mut spec = serde_json::json!({
                "scope": scope,
                "type": kind,
                "config": { "bucket": "raw-bucket" }
            });
            if let Some(owner) = owner {
                spec["ownerGroup"] = json!(owner);
            }
            if !usable.is_empty() {
                spec["usableBy"] = json!(usable);
            }
            if kind == "postgresql" {
                spec["config"] = json!({ "host": "db", "database": "data" });
            }
            serde_json::from_value(serde_json::json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Connection",
                "metadata": { "name": name, "namespace": "data" },
                "spec": spec
            }))
            .expect("connection")
        };
    let volumes = vec![
        managed,
        volume("a", "shared", "analytics"),
        volume("b", "shared", "analytics"),
        volume("c", "wrong-group", "analytics"),
        volume("d", "wrong-type", "analytics"),
        volume("e", "missing-catalog", "nope"),
        volume("f", "missing-connection", "analytics"),
        volume("g", "managed-s3", "analytics"),
    ];
    let catalogs = vec![catalog("analytics", "analysts")];
    let connections = vec![
        connection("shared", "s3", "group", Some("analysts"), &[]),
        connection("wrong-group", "s3", "group", Some("others"), &[]),
        connection("wrong-type", "postgresql", "group", Some("analysts"), &[]),
        connection("managed-s3", "s3", "managed", None, &["analysts"]),
    ];
    assert_eq!(
        volume_keys_from(&volumes, &catalogs, &connections),
        vec![
            nova::VolumeKey {
                connection: "managed-s3".into()
            },
            nova::VolumeKey {
                connection: "shared".into()
            }
        ]
    );
}

#[test]
fn the_catalog_principals_include_the_trino_client() {
    let names: Vec<String> = catalog_principals("data")
        .iter()
        .map(|sp| sp.metadata.name.clone().expect("name"))
        .collect();
    assert_eq!(names, vec!["catalog-operator", "catalog-trino"]);
    for sp in catalog_principals("data") {
        assert_eq!(sp.spec.purpose, PrincipalPurpose::Catalog);
        assert_eq!(sp.spec.owner_group, "stardelt-admins");
        let trino = sp.metadata.name.as_deref() == Some("catalog-trino");
        assert_eq!(
            sp.spec.audiences,
            if trino {
                vec![
                    PrincipalAudience::Lakekeeper,
                    PrincipalAudience::LakekeeperTrino,
                ]
            } else {
                vec![PrincipalAudience::Lakekeeper]
            },
            "{:?}",
            sp.metadata.name
        );
    }
}

#[test]
fn only_the_trino_catalog_client_carries_the_trusted_engine_audience() {
    let carriers: Vec<String> = catalog_principals("data")
        .into_iter()
        .filter(|sp| {
            sp.spec
                .audiences
                .contains(&PrincipalAudience::LakekeeperTrino)
        })
        .map(|sp| sp.metadata.name.expect("name"))
        .collect();
    assert_eq!(carriers, vec!["catalog-trino"]);
}

#[tokio::test]
async fn a_catalog_principal_exists_only_for_mode_platform() {
    for mode in ["none", "external"] {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        assert!(
            ensure_catalog_principals(&context(client), &platform(mode, false))
                .await
                .is_none(),
            "{mode}"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "{mode} must not touch the cluster"
        );
    }
}

#[test]
fn read_keys_needs_both_keys() {
    let mut data = BTreeMap::new();
    data.insert("access-key".to_string(), ByteString(b"AK".to_vec()));
    let mut secret = Secret {
        data: Some(data.clone()),
        ..Default::default()
    };
    assert!(read_keys(&secret).is_none());
    data.insert("secret-key".to_string(), ByteString(b"SK".to_vec()));
    secret.data = Some(data);
    assert_eq!(read_keys(&secret).unwrap().access_key, "AK");
}

#[test]
fn read_sts_key_is_additive() {
    let mut data = BTreeMap::new();
    data.insert("access-key".to_string(), ByteString(b"AK".to_vec()));
    let mut secret = Secret {
        data: Some(data.clone()),
        ..Default::default()
    };
    assert!(
        read_sts_key(&secret).is_none(),
        "an install from before #262"
    );
    data.insert("sts-signing-key".to_string(), ByteString(b"STS".to_vec()));
    secret.data = Some(data);
    assert_eq!(read_sts_key(&secret).as_deref(), Some("STS"));
}

#[test]
fn a_cluster_is_ready_only_with_a_true_ready_condition() {
    let mut cluster = catalog_cluster("main", "data", crate::crd::Profile::Demo);
    assert!(!cluster_ready(&cluster));
    cluster.data["status"] =
        serde_json::json!({"conditions": [{"type": "Ready", "status": "False"}]});
    assert!(!cluster_ready(&cluster));
    cluster.data["status"] =
        serde_json::json!({"conditions": [{"type": "Ready", "status": "True"}]});
    assert!(cluster_ready(&cluster));
}

/// Every request a mock client saw: method, path, body.
type Recorded = Arc<Mutex<Vec<(String, String, String)>>>;

/// A kube client that answers `GET secrets/stardelt-s3-creds` with a complete
/// Secret (or 404) and echoes every PATCH body back. Every request is recorded.
fn mock_client(secret_present: bool) -> (kube::Client, Recorded) {
    mock_client_lists(secret_present, "[]", "[]")
}

/// [`mock_client`] with items in the `serviceaccounts` and `rolebindings` list answers of
/// the `data` namespace: the slice-7 cleanup lists both to find pre-slice-7 per-group
/// driver leftovers (#3502 re-review Medium).
fn mock_client_lists(
    secret_present: bool,
    service_accounts: &'static str,
    role_bindings: &'static str,
) -> (kube::Client, Recorded) {
    mock_client_answers(secret_present, service_accounts, role_bindings, 200, 200)
}

/// [`mock_client_lists`] with a configurable status for the two list GETs and every DELETE:
/// the 404-ignored and the reported error arms of the slice-7 cleanup need both
/// (#3502 re-review Medium).
fn mock_client_answers(
    secret_present: bool,
    service_accounts: &'static str,
    role_bindings: &'static str,
    list_status: u16,
    delete_status: u16,
) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let failure = |code: u16| {
                format!(
                    r#"{{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"{}","code":{code},"message":"boom"}}"#,
                    if code == 404 {
                        "NotFound"
                    } else {
                        "InternalError"
                    }
                )
            };
            let (status, document) = if method == "PATCH" {
                (200, body)
            } else if method == "DELETE" {
                if delete_status == 200 {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.to_string(),
                    )
                } else {
                    (delete_status, failure(delete_status))
                }
            } else if method == "GET" && path == "/api/v1/namespaces/data/serviceaccounts" {
                if list_status == 200 {
                    (
                        200,
                        format!(
                            r#"{{"apiVersion":"v1","kind":"ServiceAccountList","items":{service_accounts}}}"#
                        ),
                    )
                } else {
                    (list_status, failure(list_status))
                }
            } else if method == "GET"
                && path == "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings"
            {
                if list_status == 200 {
                    (
                        200,
                        format!(
                            r#"{{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBindingList","items":{role_bindings}}}"#
                        ),
                    )
                } else {
                    (list_status, failure(list_status))
                }
            } else if method == "GET" && path == "/api/v1/namespaces/default/services/kubernetes" {
                (
                        200,
                        r#"{"apiVersion":"v1","kind":"Service","metadata":{"name":"kubernetes","namespace":"default"},"spec":{"clusterIP":"10.43.0.1"}}"#.to_string(),
                    )
            } else if method == "GET" && path == "/api/v1/namespaces/default/endpoints/kubernetes" {
                (
                        200,
                        r#"{"apiVersion":"v1","kind":"Endpoints","metadata":{"name":"kubernetes","namespace":"default"},"subsets":[{"addresses":[{"ip":"192.168.178.135"}],"ports":[{"name":"https","port":6443,"protocol":"TCP"}]}]}"#.to_string(),
                    )
            } else if secret_present {
                // base64 of: http://seaweedfs-s3.data.svc.cluster.local:8333 / lakehouse / us-east-1
                (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds"},"data":{"endpoint":"aHR0cDovL3NlYXdlZWRmcy1zMy5kYXRhLnN2Yy5jbHVzdGVyLmxvY2FsOjgzMzM=","bucket":"bGFrZWhvdXNl","region":"dXMtZWFzdC0x"}}"#.to_string(),
                    )
            } else {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "data"), requests)
}

/// A kube client for the store: `GET …/secrets/openbao-init` is 404, `POST …/v1/sys/init`
/// answers `init` with 200, every `PATCH` echoes its body. Requests are recorded.
fn mock_store_client(init: &'static str) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let (status, document) = if method == "POST" {
                (200, init.to_string())
            } else if method == "PATCH" {
                (200, body)
            } else {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

/// A kube client for the leftover cluster store: `GET` and `DELETE` on
/// `/apis/external-secrets.io/v1/clustersecretstores/enterprise`. `present: false` answers 404
/// to both; `labels` is the document's label map.
fn mock_cluster_store(labels: serde_json::Value, present: bool) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let labels = labels.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                String::from_utf8_lossy(&body).to_string(),
            ));
            let (status, document) = if !present {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            } else if method == "DELETE" {
                (
                    200,
                    r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.to_string(),
                )
            } else {
                (
                    200,
                    serde_json::json!({
                        "apiVersion": "external-secrets.io/v1",
                        "kind": "ClusterSecretStore",
                        "metadata": { "name": "enterprise", "labels": labels },
                    })
                    .to_string(),
                )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

/// A kube client for the namespace: `GET /api/v1/namespaces/stardelt` answers `labels`,
/// every `PATCH` echoes its body. Requests are recorded.
fn mock_namespace(labels: serde_json::Value) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let labels = labels.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let document = if method == "PATCH" {
                body
            } else {
                serde_json::json!({
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": { "name": "stardelt", "labels": labels },
                })
                .to_string()
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(200)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

fn external_with_groups() -> PlatformInstanceSpec {
    let mut spec = platform("external", false);
    spec.secrets.mode = SecretsMode::External;
    spec.secrets.groups = vec!["shop".into()];
    spec
}

#[tokio::test]
async fn a_leftover_cluster_store_is_removed() {
    let (client, requests) = mock_cluster_store(
        serde_json::json!({
            "app.kubernetes.io/managed-by": "stardelt-operator",
            "stardelt.io/component": "secret-store",
        }),
        true,
    );
    let status = ensure_external_store(&context(client), &external_with_groups())
        .await
        .expect("a status");
    assert!(status.ready, "{:?}", status.message);
    assert!(
        status.message.as_deref().unwrap_or("").contains("removed"),
        "{:?}",
        status.message
    );
    let seen = requests.lock().expect("requests poisoned").clone();
    assert_eq!(seen[0].0, "GET");
    assert_eq!(
        seen[0].1,
        "/apis/external-secrets.io/v1/clustersecretstores/enterprise"
    );
    assert!(
        seen.iter().any(|(m, p, _)| m == "DELETE"
            && p == "/apis/external-secrets.io/v1/clustersecretstores/enterprise"),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_cluster_store_of_another_install_is_not_deleted() {
    let (client, requests) = mock_cluster_store(
        serde_json::json!({ "app.kubernetes.io/managed-by": "someone-else" }),
        true,
    );
    let status = ensure_external_store(&context(client), &external_with_groups())
        .await
        .expect("a status");
    assert!(!status.ready);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .contains("not managed by stardelt-operator"),
        "{:?}",
        status.message
    );
    assert!(
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .all(|(m, _, _)| m != "DELETE"),
        "a foreign store must never be deleted"
    );
}

#[tokio::test]
async fn a_missing_cluster_store_is_not_an_error() {
    let (client, requests) = mock_cluster_store(serde_json::json!({}), false);
    let status = ensure_external_store(&context(client), &external_with_groups())
        .await
        .expect("a status");
    assert!(status.ready, "{:?}", status.message);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .contains("no cluster-scoped store to remove"),
        "{:?}",
        status.message
    );
    assert!(
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .all(|(m, _, _)| m != "DELETE")
    );
}

/// A kube client for group stores: the init Secret is present or 404, the Kubernetes auth
/// method is not enabled yet, and every PATCH/PUT/POST to the API is accepted.
fn mock_client_with_init(root_token: &str, init_present: bool) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let root_token_b64 = serde_json::to_value(ByteString(root_token.as_bytes().to_vec()))
        .expect("serialize token")
        .as_str()
        .expect("base64 string")
        .to_string();
    let init_secret = format!(
        r#"{{"apiVersion":"v1","kind":"Secret","metadata":{{"name":"openbao-init"}},"data":{{"root-token":"{root_token_b64}","recovery-key":"cmVj"}}}}"#
    );
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let init_secret = init_secret.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let (status, document) = if method == "PATCH" {
                (200, body)
            } else if path.ends_with("/secrets/openbao-init") && method == "GET" {
                if init_present {
                    (200, init_secret)
                } else {
                    (
                            404,
                            r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                        )
                }
            } else if path.ends_with("/proxy/v1/sys/auth") && method == "GET" {
                (200, "{}".to_string())
            } else if method == "PUT" || method == "POST" {
                (204, String::new())
            } else {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

fn context(client: kube::Client) -> Context {
    Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    )
}

fn lakehouse() -> Lakehouse {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
        "spec": { "dryRun": false }
    }))
    .expect("deserialize Lakehouse")
}

fn platform(mode: &str, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "baseDomain": "example.com",
            "dryRun": dry_run,
            "identity": { "mode": mode },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

fn platform_store() -> PlatformInstanceSpec {
    let mut spec = platform("platform", false);
    spec.secrets.mode = SecretsMode::Platform;
    spec
}

#[tokio::test]
async fn keycloak_pg_exists_only_for_mode_platform() {
    for mode in ["none", "external"] {
        let (client, requests) = mock_client(true);
        assert!(
            ensure_keycloak_pg(&context(client), &platform(mode, false))
                .await
                .is_none(),
            "{mode}"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "{mode} must not touch the cluster"
        );
    }
}

#[tokio::test]
async fn keycloak_pg_dry_run_plans_only_the_cluster() {
    let (client, requests) = mock_client(true);
    let status = ensure_keycloak_pg(&context(client), &platform("platform", true))
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Cluster keycloak-pg")
    );
    let requests = requests.lock().expect("requests poisoned");
    let paths: Vec<_> = requests
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .map(|(_, path, _)| path.as_str())
        .collect();
    assert_eq!(
        paths,
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/keycloak-pg"]
    );
}

#[tokio::test]
async fn keycloak_pg_applies_the_cluster_then_the_backup() {
    let (client, requests) = mock_client(true);
    let status = ensure_keycloak_pg(&context(client), &platform("platform", false))
        .await
        .expect("a status");
    assert_eq!(status.name, "keycloak-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the database to become Ready")
    );
    let requests = requests.lock().expect("requests poisoned");
    let patches: Vec<_> = requests
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .collect();
    assert_eq!(patches.len(), 2, "cluster, then the schedule");
    assert_eq!(
        patches[0].1,
        "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/keycloak-pg"
    );
    assert_eq!(
        patches[1].1,
        "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/keycloak-pg-daily"
    );
    let backup: serde_json::Value = serde_json::from_str(&patches[1].2).expect("JSON body");
    assert_eq!(backup["kind"], "ScheduledBackup");
    assert_eq!(backup["spec"]["cluster"]["name"], "keycloak-pg");
}

#[tokio::test]
async fn barman_cloud_applies_the_six_object_stores() {
    let (client, requests) = mock_client(true);
    let status = ensure_barman_cloud(&context(client), &platform("platform", false)).await;
    assert_eq!(status.name, "barman-cloud-backups");
    assert!(status.ready);
    assert_eq!(status.message.as_deref(), Some("six ObjectStores applied"));
    let requests = requests.lock().expect("requests poisoned");
    let paths: Vec<_> = requests
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .map(|(_, path, _)| path.as_str())
        .collect();
    assert_eq!(
        paths,
        [
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/nova-pg-backups",
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/lakekeeper-pg-backups",
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/openfga-pg-backups",
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/keycloak-pg-backups",
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/superset-pg-backups",
            "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/airflow-pg-backups",
        ]
    );
}

#[tokio::test]
async fn barman_cloud_dry_run_plans_six_object_stores() {
    let (client, requests) = mock_client(true);
    let status = ensure_barman_cloud(&context(client), &platform("platform", true)).await;
    assert_eq!(status.name, "barman-cloud-backups");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): six ObjectStores")
    );
    assert!(
        requests.lock().expect("requests poisoned").is_empty(),
        "dry-run must write nothing"
    );
}

#[tokio::test]
async fn discovery_is_published_once_the_warehouse_is_bootstrapped() {
    let (client, requests) = mock_client(true);
    let status = ensure_discovery(&context(client), &lakehouse(), "data", true, false).await;
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "discovery");
    assert_eq!(
        status.message.as_deref(),
        Some("published ConfigMap main-discovery")
    );
    let requests = requests.lock().expect("requests poisoned");
    let patch = requests
        .iter()
        .find(|(method, _, _)| method == "PATCH")
        .expect("a server-side apply");
    assert_eq!(patch.1, "/api/v1/namespaces/data/configmaps/main-discovery");
    let body: serde_json::Value = serde_json::from_str(&patch.2).expect("JSON body");
    // Server-side apply needs the type in the body.
    assert_eq!(body["apiVersion"], "v1");
    assert_eq!(body["kind"], "ConfigMap");
    assert_eq!(
        body["data"]["trinoUrl"],
        "http://trino.data.svc.cluster.local:8080"
    );
    assert_eq!(
        body["data"]["s3Endpoint"],
        "http://seaweedfs-s3.data.svc.cluster.local:8333"
    );
    assert_eq!(body["data"]["s3Bucket"], "lakehouse");
    assert_eq!(body["metadata"]["ownerReferences"][0]["name"], "main");
}

#[tokio::test]
async fn discovery_waits_for_the_bootstrap_and_touches_nothing() {
    let (client, requests) = mock_client(true);
    let status = ensure_discovery(&context(client), &lakehouse(), "data", false, false).await;
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the warehouse bootstrap")
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn discovery_waits_for_the_s3_secret() {
    let (client, requests) = mock_client(false);
    let status = ensure_discovery(&context(client), &lakehouse(), "data", true, false).await;
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for Secret stardelt-s3-creds")
    );
    assert!(
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .all(|(method, _, _)| method == "GET"),
        "nothing may be applied without the Secret"
    );
}

/// A kube client for the Keycloak workload: `GET secrets/<name>` answers 404 for the names
/// in `missing` and a Secret otherwise; a PATCH echoes the applied object, adding
/// `status.availableReplicas` to the Deployment when `available_replicas` is set. Every
/// request is recorded.
fn keycloak_client(missing: &[&str], available_replicas: Option<i32>) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let missing: Vec<String> = missing.iter().map(|name| name.to_string()).collect();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let missing = missing.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let (status, document) = if method == "PATCH" {
                match (available_replicas, path.contains("/deployments/")) {
                    (Some(replicas), true) => {
                        let mut applied: serde_json::Value =
                            serde_json::from_str(&body).expect("the applied Deployment");
                        applied["status"] = serde_json::json!({ "availableReplicas": replicas });
                        (200, applied.to_string())
                    }
                    _ => (200, body),
                }
            } else if missing.iter().any(|name| path.ends_with(name.as_str())) {
                (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
            } else {
                (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"present"}}"#
                        .to_string(),
                )
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

/// The paths of the server-side applies a request log holds, in order.
fn applied_paths(requests: &Recorded) -> Vec<String> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .map(|(_, path, _)| path.clone())
        .collect()
}

#[tokio::test]
async fn the_keycloak_workload_exists_only_for_mode_platform() {
    for mode in ["none", "external"] {
        let (client, requests) = keycloak_client(&[], None);
        assert!(
            ensure_keycloak(&context(client), &platform(mode, false), &owner())
                .await
                .is_none(),
            "{mode}"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "{mode} must not touch the cluster"
        );
    }
}

#[tokio::test]
async fn keycloak_waits_for_the_identity_secrets_and_applies_nothing() {
    let (client, requests) =
        keycloak_client(&["stardelt-realm-admin", "stardelt-oidc-clients"], None);
    let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
        .await
        .expect("a status");
    assert_eq!(status.name, "keycloak");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for identity secrets: stardelt-realm-admin, stardelt-oidc-clients")
    );
    assert!(
        applied_paths(&requests).is_empty(),
        "no ConfigMap, Service or Deployment may be applied without the Secrets"
    );
}

#[tokio::test]
async fn keycloak_dry_run_plans_the_config_maps_the_service_and_the_deployment() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_keycloak(&context(client), &platform("platform", true), &owner())
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Deployment keycloak")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/api/v1/namespaces/stardelt/configmaps/keycloak-realm",
            "/api/v1/namespaces/stardelt/configmaps/keycloak-env",
            "/api/v1/namespaces/stardelt/services/keycloak",
            "/apis/networking.k8s.io/v1/namespaces/stardelt/networkpolicies/keycloak-ingress",
            "/apis/apps/v1/namespaces/stardelt/deployments/keycloak",
        ]
        .map(str::to_string)
    );
    // A server-side apply carries the type, so the API server validates a real object.
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/keycloak"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    assert_eq!(body["kind"], "Deployment");
    assert_eq!(
        body["spec"]["template"]["spec"]["containers"][0]["image"],
        crate::keycloak::IMAGE
    );
}

#[tokio::test]
async fn keycloak_applies_the_workload_and_reports_it_running() {
    let (client, requests) = keycloak_client(&[], Some(1));
    let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
        .await
        .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("running"));
    assert_eq!(
        applied_paths(&requests).len(),
        5,
        "two ConfigMaps, the Service, the NetworkPolicy, then the Deployment"
    );
}

#[tokio::test]
async fn keycloak_waits_for_its_deployment_to_become_ready() {
    let (client, _requests) = keycloak_client(&[], None);
    let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the Deployment to become ready")
    );
}

/// A fake API server for the identity Secrets: GET answers from `store`, a server-side apply
/// stores the object (as the API server would), a merge patch merges `stringData` into
/// `data`, and a dry-run PATCH is validated but not persisted. Every request is recorded.
type Store = Arc<Mutex<BTreeMap<String, serde_json::Value>>>;

fn identity_client(
    initial: BTreeMap<String, serde_json::Value>,
) -> (kube::Client, Store, Recorded) {
    let store: Store = Arc::new(Mutex::new(initial));
    let recorder: Recorded = Arc::default();
    let service_store = store.clone();
    let service_recorder = recorder.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let store = service_store.clone();
        let recorder = service_recorder.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        let dry_run = request
            .uri()
            .query()
            .is_some_and(|query| query.contains("dryRun"));
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let name = path.rsplit('/').next().expect("a name").to_string();
            let (status, document) = if method == "GET" {
                match store.lock().expect("store poisoned").get(&name) {
                        Some(object) => (200, object.to_string()),
                        None => (
                            404,
                            r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#
                                .to_string(),
                        ),
                    }
            } else if dry_run {
                (200, body)
            } else {
                let patch: serde_json::Value = serde_json::from_str(&body).expect("a JSON body");
                let mut store = store.lock().expect("store poisoned");
                let inserted = name.clone();
                let object = store.entry(name).or_insert_with(|| {
                    serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Secret",
                        "metadata": { "name": inserted },
                        "data": {},
                    })
                });
                match patch.get("stringData").and_then(|value| value.as_object()) {
                    Some(string_data) => {
                        let data = object["data"].as_object_mut().expect("data");
                        // The API server stores `stringData` base64-encoded under `data`.
                        for (key, value) in string_data {
                            data.insert(
                                key.clone(),
                                serde_json::Value::String(standard_base64(
                                    value.as_str().unwrap_or_default().as_bytes(),
                                )),
                            );
                        }
                    }
                    None => *object = patch,
                }
                (200, object.to_string())
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), store, recorder)
}

/// Standard base64 (RFC 4648 section 4) with padding, as the API server stores a Secret value.
fn standard_base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let group = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for position in 0..4 {
            if position <= chunk.len() {
                out.push(char::from(
                    ALPHABET[((group >> (18 - 6 * position)) & 63) as usize],
                ));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// How many writes a request log holds.
fn patch_count(requests: &Recorded) -> usize {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .count()
}

/// The body of the first PATCH against Secret `name`.
fn applied_secret(requests: &Recorded, name: &str) -> serde_json::Value {
    let suffix = format!("/secrets/{name}");
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .find(|(method, path, _)| method == "PATCH" && path.ends_with(&suffix))
        .map(|(_, _, body)| serde_json::from_str(body).expect("a JSON body"))
        .expect("an applied Secret")
}

/// A base64 string for 48 bytes: 64 characters, no padding (`openssl rand -hex 24`).
fn assert_base64_of_48_bytes(value: &str) {
    assert_eq!(value.len(), 64, "not 48 bytes of base64");
    assert!(
        value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/'),
        "not base64"
    );
}

fn secret_object(name: &str, data: &[(&str, &str)]) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": { "name": name },
        "data": data
            .iter()
            .map(|(key, value)| {
                ((*key).to_string(), serde_json::Value::String((*value).to_string()))
            })
            .collect::<serde_json::Map<_, _>>(),
    })
}

#[tokio::test]
async fn identity_secrets_exist_only_for_mode_platform() {
    for mode in ["none", "external"] {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        assert!(
            ensure_identity_secrets(&context(client), &platform(mode, false))
                .await
                .is_none(),
            "{mode}"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "{mode} must not touch the cluster"
        );
    }
}

#[tokio::test]
async fn identity_secrets_are_created_with_the_script_keys_and_kept_on_a_second_reconcile() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_identity_secrets(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "identity-secrets");
    assert_eq!(
        status.message.as_deref(),
        Some("ready: created 3 / kept 0"),
        "counts, never values"
    );
    assert_eq!(patch_count(&requests), 3, "one apply per Secret");

    let admin = applied_secret(&requests, "keycloak-admin");
    assert_eq!(admin["apiVersion"], "v1");
    assert_eq!(admin["kind"], "Secret");
    assert_eq!(admin["metadata"]["name"], "keycloak-admin");
    assert_eq!(
        admin["metadata"]["labels"]["app.kubernetes.io/part-of"],
        "stardelt"
    );
    assert!(
        admin["metadata"].get("ownerReferences").is_none(),
        "the realm owns the credentials"
    );
    assert_eq!(admin["data"]["username"], "YWRtaW4=", "base64 of admin");
    assert_base64_of_48_bytes(admin["data"]["password"].as_str().expect("a password"));

    let realm_admin = applied_secret(&requests, "stardelt-realm-admin");
    assert_eq!(realm_admin["data"]["username"], "YWRtaW4=");
    assert_base64_of_48_bytes(
        realm_admin["data"]["password"]
            .as_str()
            .expect("a password"),
    );

    let clients = applied_secret(&requests, "stardelt-oidc-clients");
    let data = clients["data"].as_object().expect("data");
    assert_eq!(
        data.keys().collect::<Vec<_>>(),
        [
            "airflow",
            "jupyterhub",
            "nova",
            "pipeline-runner",
            "superset",
            "trino",
            "trino-group-sync"
        ]
    );
    let mut credentials: Vec<&str> = Vec::new();
    for applied in [&admin, &realm_admin, &clients] {
        for (key, value) in applied["data"].as_object().expect("data") {
            if key != "username" {
                credentials.push(value.as_str().expect("a base64 string"));
            }
        }
    }
    assert_eq!(credentials.len(), 9, "two passwords and seven clients");
    let unique: std::collections::BTreeSet<&str> = credentials.iter().copied().collect();
    assert_eq!(unique.len(), 9, "two credentials are identical");

    // The mock now serves the objects it stored; a second reconcile must change nothing.
    let before = store.lock().expect("store poisoned").clone();
    let status = ensure_identity_secrets(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 3"));
    assert_eq!(patch_count(&requests), 3, "a reconcile may not write");
    assert_eq!(
        *store.lock().expect("store poisoned"),
        before,
        "a credential was rewritten"
    );
}

#[tokio::test]
async fn an_existing_identity_secret_gets_only_its_missing_keys() {
    let initial = BTreeMap::from([
        (
            "keycloak-admin".to_string(),
            secret_object(
                "keycloak-admin",
                &[
                    ("username", "YWRtaW4="),
                    ("password", "b2xkLWtleWNsb2FrLXBhc3N3b3Jk"),
                ],
            ),
        ),
        (
            "stardelt-realm-admin".to_string(),
            secret_object(
                "stardelt-realm-admin",
                &[
                    ("username", "YWRtaW4="),
                    ("password", "b2xkLXJlYWxtLXBhc3N3b3Jk"),
                ],
            ),
        ),
        (
            "stardelt-oidc-clients".to_string(),
            secret_object(
                "stardelt-oidc-clients",
                &[
                    ("nova", "b2xkLW5vdmE="),
                    ("superset", "b2xkLXN1cGVyc2V0"),
                    ("airflow", "b2xkLWFpcmZsb3c="),
                    ("jupyterhub", "b2xkLWp1cHl0ZXJodWI="),
                ],
            ),
        ),
    ]);
    let (client, store, requests) = identity_client(initial);
    let status = ensure_identity_secrets(&context(client), &platform("platform", false))
        .await
        .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 3"));
    assert_eq!(
        patch_count(&requests),
        1,
        "only the Secret with missing keys"
    );

    let patch = applied_secret(&requests, "stardelt-oidc-clients");
    let added = patch["stringData"].as_object().expect("stringData");
    assert_eq!(
        added.keys().collect::<Vec<_>>(),
        ["pipeline-runner", "trino", "trino-group-sync"]
    );
    for value in added.values() {
        let value = value.as_str().expect("a plain value");
        assert_eq!(value.len(), 48);
        assert!(
            value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "not lower-case hex"
        );
    }

    // Every key the Secret already had kept its value.
    let store = store.lock().expect("store poisoned");
    let data = store["stardelt-oidc-clients"]["data"]
        .as_object()
        .expect("data");
    for (key, value) in [
        ("nova", "b2xkLW5vdmE="),
        ("superset", "b2xkLXN1cGVyc2V0"),
        ("airflow", "b2xkLWFpcmZsb3c="),
        ("jupyterhub", "b2xkLWp1cHl0ZXJodWI="),
    ] {
        assert_eq!(data[key], value, "{key} was rewritten");
    }
    assert_eq!(
        store["keycloak-admin"]["data"]["password"],
        "b2xkLWtleWNsb2FrLXBhc3N3b3Jk"
    );
    assert_eq!(
        store["stardelt-realm-admin"]["data"]["password"],
        "b2xkLXJlYWxtLXBhc3N3b3Jk"
    );
}

#[tokio::test]
async fn identity_secrets_dry_run_writes_nothing() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let status = ensure_identity_secrets(&context(client), &platform("platform", true))
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
    assert_eq!(patch_count(&requests), 3);
    assert!(
        store.lock().expect("store poisoned").is_empty(),
        "dry-run persisted a Secret"
    );
}

/// A platform spec with the `lakehouse` pillar switched on or off.
fn platform_with_lakehouse(lakehouse: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "dryRun": dry_run,
            "pillars": { "lakehouse": lakehouse },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

#[tokio::test]
async fn nova_pg_exists_only_with_the_lakehouse_pillar() {
    let (client, requests) = mock_client(true);
    assert!(
        ensure_nova_pg(&context(client), &platform_with_lakehouse(false, false))
            .await
            .is_none()
    );
    assert!(
        requests.lock().expect("requests poisoned").is_empty(),
        "without the pillar the cluster must not be touched"
    );
}

#[tokio::test]
async fn nova_pg_dry_run_plans_only_the_cluster() {
    let (client, requests) = mock_client(true);
    let status = ensure_nova_pg(&context(client), &platform_with_lakehouse(true, true))
        .await
        .expect("a status");
    assert_eq!(status.name, "nova-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Cluster nova-pg")
    );
    assert_eq!(
        applied_paths(&requests),
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/nova-pg"].map(str::to_string)
    );
}

#[tokio::test]
async fn nova_pg_applies_the_cluster_then_the_backup() {
    let (client, requests) = mock_client(true);
    let status = ensure_nova_pg(&context(client), &platform_with_lakehouse(true, false))
        .await
        .expect("a status");
    assert_eq!(status.name, "nova-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the database to become Ready")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/nova-pg",
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/nova-pg-daily",
        ]
        .map(str::to_string)
    );
}

#[tokio::test]
async fn superset_pg_exists_only_with_the_dashboards_pillar() {
    let (client, requests) = mock_client(true);
    assert!(
        ensure_superset_pg(&context(client), &platform_with_dashboards(false, false))
            .await
            .is_none()
    );
    assert!(
        requests.lock().expect("requests poisoned").is_empty(),
        "without the pillar the cluster must not be touched"
    );
}

#[tokio::test]
async fn superset_pg_dry_run_plans_only_the_cluster() {
    let (client, requests) = mock_client(true);
    let status = ensure_superset_pg(&context(client), &platform_with_dashboards(true, true))
        .await
        .expect("a status");
    assert_eq!(status.name, "superset-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Cluster superset-pg")
    );
    assert_eq!(
        applied_paths(&requests),
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/superset-pg"]
            .map(str::to_string)
    );
}

#[tokio::test]
async fn superset_pg_applies_the_cluster_then_the_backup() {
    let (client, requests) = mock_client(true);
    let status = ensure_superset_pg(&context(client), &platform_with_dashboards(true, false))
        .await
        .expect("a status");
    assert_eq!(status.name, "superset-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the database to become Ready")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/superset-pg",
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/superset-pg-daily",
        ]
        .map(str::to_string)
    );
}

#[tokio::test]
async fn airflow_pg_exists_only_with_the_pipelines_pillar() {
    let (client, requests) = mock_client(true);
    assert!(
        ensure_airflow_pg(&context(client), &platform_with_pipelines(false, false))
            .await
            .is_none()
    );
    assert!(
        requests.lock().expect("requests poisoned").is_empty(),
        "without the pillar the cluster must not be touched"
    );
}

#[tokio::test]
async fn airflow_pg_dry_run_plans_only_the_cluster() {
    let (client, requests) = mock_client(true);
    let status = ensure_airflow_pg(&context(client), &platform_with_pipelines(true, true))
        .await
        .expect("a status");
    assert_eq!(status.name, "airflow-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Cluster airflow-pg")
    );
    assert_eq!(
        applied_paths(&requests),
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/airflow-pg"].map(str::to_string)
    );
}

#[tokio::test]
async fn airflow_pg_applies_the_cluster_then_the_backup() {
    let (client, requests) = mock_client(true);
    let status = ensure_airflow_pg(&context(client), &platform_with_pipelines(true, false))
        .await
        .expect("a status");
    assert_eq!(status.name, "airflow-pg");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the database to become Ready")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/airflow-pg",
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/airflow-pg-daily",
        ]
        .map(str::to_string)
    );
}

#[tokio::test]
async fn the_nova_session_key_exists_only_with_the_lakehouse_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    assert!(
        ensure_nova_session(&context(client), &platform_with_lakehouse(false, false))
            .await
            .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_nova_session_key_is_generated_once_and_kept() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform_with_lakehouse(true, false);
    let status = ensure_nova_session(&ctx, &spec).await.expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "nova-session");
    assert_eq!(status.message.as_deref(), Some("ready: created 1 / kept 0"));
    assert_eq!(patch_count(&requests), 1);
    let secret = applied_secret(&requests, "stardelt-nova-session");
    assert_eq!(secret["kind"], "Secret");
    assert_eq!(
        secret["metadata"]["labels"]["app.kubernetes.io/part-of"],
        "stardelt"
    );
    let data = secret["data"].as_object().expect("data");
    assert_eq!(data.keys().collect::<Vec<_>>(), ["session"]);
    assert_base64_of_48_bytes(data["session"].as_str().expect("a key"));

    // The second reconcile reads the stored Secret and writes nothing.
    let before = store.lock().expect("store poisoned").clone();
    let status = ensure_nova_session(&ctx, &spec).await.expect("a status");
    assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 1"));
    assert_eq!(patch_count(&requests), 1, "a reconcile may not write");
    assert_eq!(
        *store.lock().expect("store poisoned"),
        before,
        "the session key was rewritten"
    );
}

#[tokio::test]
async fn the_nova_session_key_dry_run_writes_nothing() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let status = ensure_nova_session(&context(client), &platform_with_lakehouse(true, true))
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
    assert_eq!(patch_count(&requests), 1);
    assert!(store.lock().expect("store poisoned").is_empty());
}

#[tokio::test]
async fn the_query_log_token_is_generated_once_and_kept() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform_with_lakehouse(true, false);
    let status = ensure_nova_events(&ctx, &spec).await.expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "nova-events");
    assert_eq!(status.message.as_deref(), Some("ready: created 1 / kept 0"));
    assert_eq!(patch_count(&requests), 1);
    let secret = applied_secret(&requests, "nova-events");
    assert_eq!(secret["kind"], "Secret");
    assert_eq!(
        secret["metadata"]["labels"]["app.kubernetes.io/part-of"],
        "stardelt"
    );
    let data = secret["data"].as_object().expect("data");
    assert_eq!(data.keys().collect::<Vec<_>>(), ["token"]);
    assert_base64_of_48_bytes(data["token"].as_str().expect("a token"));

    // The second reconcile reads the stored Secret and writes nothing.
    let before = store.lock().expect("store poisoned").clone();
    let status = ensure_nova_events(&ctx, &spec).await.expect("a status");
    assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 1"));
    assert_eq!(patch_count(&requests), 1, "a reconcile may not write");
    assert_eq!(
        *store.lock().expect("store poisoned"),
        before,
        "the token was rewritten"
    );
}

#[tokio::test]
async fn nova_exists_only_with_the_lakehouse_pillar() {
    let (client, requests) = keycloak_client(&[], Some(1));
    assert!(
        ensure_nova(
            &context(client),
            &platform_with_lakehouse(false, false),
            &owner()
        )
        .await
        .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn nova_waits_for_its_secrets_and_applies_nothing() {
    let (client, requests) = keycloak_client(&["nova-pg-app", "stardelt-nova-session"], None);
    let status = ensure_nova(
        &context(client),
        &platform_with_lakehouse(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.name, "nova");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for secrets: nova-pg-app, stardelt-nova-session")
    );
    assert!(
        applied_paths(&requests).is_empty(),
        "nothing may be applied without the Secrets"
    );
}

#[tokio::test]
async fn nova_dry_run_plans_every_object_in_order() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_nova(
        &context(client),
        &platform_with_lakehouse(true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Deployment nova")
    );
    let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
    assert_eq!(
            applied_paths(&requests),
            [
                "/api/v1/namespaces/stardelt/serviceaccounts/nova".to_string(),
                format!("{rbac}/roles/nova-workload-reader"),
                format!("{rbac}/roles/nova-connections"),
                format!("{rbac}/roles/nova-sharing"),
                format!("{rbac}/roles/nova-pipelines"),
                format!("{rbac}/roles/nova-agent"),
                format!("{rbac}/roles/nova-agentpods"),
                format!("{rbac}/rolebindings/nova-workload-reader"),
                format!("{rbac}/rolebindings/nova-connections"),
                format!("{rbac}/rolebindings/nova-sharing"),
                format!("{rbac}/rolebindings/nova-pipelines"),
                format!("{rbac}/rolebindings/nova-agent"),
                format!("{rbac}/rolebindings/nova-agentpods"),
                "/apis/rbac.authorization.k8s.io/v1/clusterroles/nova-agent-token-reviewer-stardelt"
                    .to_string(),
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/nova-agent-token-reviewer-stardelt"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/nova-pod-label-pods"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-pods-stardelt"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/nova-pod-label-replicasets"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-replicasets-stardelt"
                    .to_string(),
                "/api/v1/namespaces/stardelt/services/nova".to_string(),
                "/apis/networking.k8s.io/v1/namespaces/stardelt/networkpolicies/nova-ingress"
                    .to_string(),
                "/apis/apps/v1/namespaces/stardelt/deployments/nova".to_string(),
            ]
        );
}

#[tokio::test]
async fn nova_ingress_names_the_platform_ingress_controller_namespace() {
    for (class_name, controller_namespace, expected) in [
        (None, None, "ingress-nginx"),
        (Some("traefik"), None, "traefik"),
        (Some("nginx"), Some("proxy-system"), "proxy-system"),
    ] {
        let (client, requests) = keycloak_client(&[], None);
        let mut spec = platform_with_lakehouse(true, true);
        spec.ingress.class_name = class_name.map(str::to_string);
        spec.ingress.controller_namespace = controller_namespace.map(str::to_string);
        ensure_nova(&context(client), &spec, &owner())
            .await
            .expect("a status");
        let requests = requests.lock().expect("requests poisoned");
        let body = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/nova-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["metadata"]["ownerReferences"][0]["kind"],
            json!("PlatformInstance"),
            "the NetworkPolicy carries the owner reference"
        );
        let peers = body["spec"]["ingress"][0]["from"]
            .as_array()
            .expect("ingress peers");
        assert_eq!(
            peers[0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
            json!(expected),
            "effective_controller_namespace() must reach the policy"
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
    }
}

#[tokio::test]
async fn the_nova_workload_carries_the_platform_instance_owner_reference() {
    let (client, requests) = keycloak_client(&[], None);
    ensure_nova(
        &context(client),
        &platform_with_lakehouse(true, true),
        &owner(),
    )
    .await
    .expect("a status");
    let requests = requests.lock().expect("requests poisoned");
    let (_, _, body) = requests
        .iter()
        .find(|(method, path, _)| method == "PATCH" && path.ends_with("/deployments/nova"))
        .expect("the Deployment is applied");
    let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
    let reference = &body["metadata"]["ownerReferences"][0];
    assert_eq!(reference["apiVersion"], json!("stardelt.io/v1alpha1"));
    assert_eq!(reference["kind"], json!("PlatformInstance"));
    assert_eq!(reference["name"], json!("cluster"));
    assert_eq!(
        reference["uid"],
        json!("6f1c2e8a-0000-4000-8000-000000000001")
    );
    assert_eq!(reference["controller"], json!(true));
}

#[tokio::test]
async fn nova_runs_the_pinned_image_and_reports_it_running() {
    let (client, requests) = keycloak_client(&[], Some(1));
    let status = ensure_nova(
        &context(client),
        &platform_with_lakehouse(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("running"));
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/nova"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    assert_eq!(body["kind"], "Deployment");
    let image = body["spec"]["template"]["spec"]["containers"][0]["image"]
        .as_str()
        .expect("an image");
    assert!(
        image.starts_with("ghcr.io/stardelt/nova"),
        "the Nova image: {image}"
    );
    assert!(
        image.contains("@sha256:"),
        "the image is pinned by digest: {image}"
    );
}

#[tokio::test]
async fn a_pinned_nova_override_reaches_the_nova_deployment() {
    let pinned = "ghcr.io/stardelt/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let (client, requests) = keycloak_client(&[], Some(1));
    let status = ensure_nova_with_lookup(
        &context(client),
        &platform_with_lakehouse(true, false),
        &owner(),
        |_| Some(pinned.to_string()),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/nova"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    assert_eq!(
        body["spec"]["template"]["spec"]["containers"][0]["image"],
        serde_json::json!(pinned)
    );
}

#[tokio::test]
async fn nova_waits_for_its_deployment_to_become_ready() {
    let (client, _requests) = keycloak_client(&[], None);
    let status = ensure_nova(
        &context(client),
        &platform_with_lakehouse(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the Deployment to become ready")
    );
}

#[tokio::test]
async fn nova_links_to_the_applications_under_the_base_domain() {
    let (client, requests) = keycloak_client(&[], Some(1));
    ensure_nova(&context(client), &platform("none", false), &owner())
        .await
        .expect("a status");
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/nova"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_array()
        .expect("env");
    let domain = env
        .iter()
        .find(|var| var["name"] == "NOVA_BASE_DOMAIN")
        .expect("NOVA_BASE_DOMAIN");
    assert_eq!(domain["value"], "example.com");
}

#[tokio::test]
async fn nova_reads_the_jupyterhub_service_token_and_the_same_idle_timeout_as_the_culler() {
    let (client, requests) = keycloak_client(&[], Some(1));
    ensure_nova(&context(client), &platform("none", false), &owner())
        .await
        .expect("a status");
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/nova"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_array()
        .expect("env");
    let names: Vec<&str> = env.iter().filter_map(|var| var["name"].as_str()).collect();
    assert!(names.contains(&"NOVA_JUPYTERHUB_API_URL"), "{names:?}");
    assert!(names.contains(&"NOVA_JUPYTERHUB_API_TOKEN"), "{names:?}");
    assert!(names.contains(&"NOVA_WORKSPACE_IDLE_SECONDS"), "{names:?}");

    let token = env
        .iter()
        .find(|var| var["name"] == "NOVA_JUPYTERHUB_API_TOKEN")
        .expect("NOVA_JUPYTERHUB_API_TOKEN");
    let source = &token["valueFrom"]["secretKeyRef"];
    assert_eq!(source["name"], "hub");
    assert_eq!(source["key"], "hub.services.nova.apiToken");
    assert_eq!(source["optional"], true);

    // The countdown equals the culler: the hub's `cull.timeout` is what stops an
    // idle server, so the two numbers must not drift apart.
    let golden: serde_json::Value =
        serde_yaml::from_str(include_str!("../values/jupyterhub.yaml")).expect("golden values");
    let cull = golden["cull"]["timeout"].as_i64().expect("cull.timeout");
    let idle = env
        .iter()
        .find(|var| var["name"] == "NOVA_WORKSPACE_IDLE_SECONDS")
        .expect("NOVA_WORKSPACE_IDLE_SECONDS");
    assert_eq!(
        idle["value"],
        cull.to_string().as_str(),
        "Nova's countdown must equal the culler"
    );
}

/// A platform spec with ingress switched on, the given identity mode and lakehouse pillar.
fn platform_with_ingress(mode: &str, lakehouse: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "baseDomain": "example.com",
            "dryRun": dry_run,
            "identity": { "mode": mode },
            "pillars": { "lakehouse": lakehouse },
            "ingress": { "enabled": true, "className": "traefik" },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

const INGRESSES: &str = "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses";

#[tokio::test]
async fn ingress_exists_only_when_it_is_enabled() {
    let (client, requests) = keycloak_client(&[], None);
    assert!(
        ensure_ingress(&context(client), &platform("platform", false), &owner())
            .await
            .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn ingress_dry_run_plans_nova_and_the_identity_provider() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("platform", true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.name, "ingress");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Ingress nova, trino, keycloak")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            format!("{INGRESSES}/nova"),
            format!("{INGRESSES}/trino"),
            format!("{INGRESSES}/keycloak")
        ]
    );
}

#[tokio::test]
async fn ingress_applies_the_objects_with_the_hosts_and_the_class() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("platform", true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: nova, trino, keycloak")
    );
    let requests = requests.lock().expect("requests poisoned");
    let body = |name: &str| -> serde_json::Value {
        let found = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with(&format!("/ingresses/{name}"))
            })
            .expect("an applied Ingress");
        serde_json::from_str(&found.2).expect("JSON body")
    };
    let nova = body("nova");
    assert_eq!(nova["kind"], "Ingress");
    assert_eq!(nova["spec"]["ingressClassName"], "traefik");
    assert_eq!(nova["spec"]["rules"][0]["host"], "example.com");
    let keycloak = body("keycloak");
    assert_eq!(keycloak["spec"]["rules"][0]["host"], "id.example.com");
}

/// A platform spec with `mode: gateway`, the given Gateway (or none) and the lakehouse pillar.
fn platform_with_gateway(
    gateway: Option<(&str, Option<&str>)>,
    lakehouse: bool,
    dry_run: bool,
) -> PlatformInstanceSpec {
    let mut ingress = serde_json::json!({ "enabled": true, "mode": "gateway" });
    if let Some((name, namespace)) = gateway {
        ingress["gateway"] = match namespace {
            Some(namespace) => serde_json::json!({ "name": name, "namespace": namespace }),
            None => serde_json::json!({ "name": name }),
        };
    }
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "baseDomain": "example.com",
            "dryRun": dry_run,
            "identity": { "mode": "platform" },
            "pillars": { "lakehouse": lakehouse },
            "ingress": ingress,
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

const HTTP_ROUTES: &str = "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes";

#[tokio::test]
async fn gateway_mode_without_a_gateway_reports_the_sentence_and_renders_nothing() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_gateway(None, true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.name, "ingress");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("spec.ingress.gateway is required when spec.ingress.mode is gateway")
    );
    assert!(applied_paths(&requests).is_empty());
}

#[tokio::test]
async fn gateway_mode_plans_http_routes_instead_of_ingresses() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_gateway(Some(("platform", None)), true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.name, "ingress");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): HTTPRoute nova, trino, keycloak")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            format!("{HTTP_ROUTES}/nova"),
            format!("{HTTP_ROUTES}/trino"),
            format!("{HTTP_ROUTES}/keycloak")
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let body = serde_json::from_str::<serde_json::Value>(
        &requests
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.ends_with("/httproutes/nova"))
            .expect("an applied HTTPRoute")
            .2,
    )
    .expect("JSON body");
    assert_eq!(body["kind"], "HTTPRoute");
    assert_eq!(body["spec"]["parentRefs"], json!([{ "name": "platform" }]));
    assert_eq!(body["spec"]["hostnames"], json!(["example.com"]));
    assert_eq!(
        body["metadata"]["ownerReferences"][0]["kind"],
        "PlatformInstance"
    );
    assert!(
        requests
            .iter()
            .all(|(_, path, _)| !path.contains("/ingresses/")),
        "mode: gateway renders no Ingress"
    );
}

/// An `HTTPRoute` document owned by `owner_uid` whose status reports `Accepted` (or not) for
/// its single parent.
fn route_status(name: &str, accepted: bool, owner_uid: &str) -> String {
    let conditions = if accepted {
        serde_json::json!([{ "type": "Accepted", "status": "True" }])
    } else {
        serde_json::json!([{ "type": "Accepted", "status": "False" }])
    };
    serde_json::json!({
        "apiVersion": "gateway.networking.k8s.io/v1",
        "kind": "HTTPRoute",
        "metadata": {
            "name": name,
            "namespace": "stardelt",
            "ownerReferences": [{
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "PlatformInstance",
                "name": "cluster",
                "uid": owner_uid,
            }],
        },
        "status": { "parents": [{ "conditions": conditions }] }
    })
    .to_string()
}

/// A kube client for the gateway arm: a `PATCH` echoes the applied object; a `GET` of an
/// `httproutes/<name>` answers that route with `Accepted` when the name is in `accepted` and
/// not accepted otherwise; a `GET` of an `ingresses/<name>` answers an `Ingress` owned by
/// `ingress_owner`; a `DELETE` is recorded and answers a `Success` status. Every request is
/// recorded.
fn route_client(accepted: &[&str], ingress_owner: &str) -> (kube::Client, Recorded) {
    let requests: Recorded = Arc::default();
    let recorder = requests.clone();
    let accepted: Vec<String> = accepted.iter().map(|name| name.to_string()).collect();
    let ingress_owner = ingress_owner.to_string();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let accepted = accepted.clone();
        let ingress_owner = ingress_owner.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            let body = String::from_utf8_lossy(&body).to_string();
            recorder.lock().expect("requests poisoned").push((
                method.clone(),
                path.clone(),
                body.clone(),
            ));
            let name = path.rsplit('/').next().unwrap_or_default().to_string();
            let (status, document) = if method == "PATCH" {
                (200, body)
            } else if method == "DELETE" {
                (
                    200,
                    r#"{"kind":"Status","status":"Success","code":200}"#.to_string(),
                )
            } else if path.contains("/httproutes/") {
                (
                    200,
                    route_status(
                        &name,
                        accepted.iter().any(|accepted| accepted == &name),
                        &ingress_owner,
                    ),
                )
            } else if path.contains("/ingresses/") {
                let document = serde_json::json!({
                    "apiVersion": "networking.k8s.io/v1",
                    "kind": "Ingress",
                    "metadata": {
                        "name": name,
                        "namespace": "stardelt",
                        "ownerReferences": [{
                            "apiVersion": "stardelt.io/v1alpha1",
                            "kind": "PlatformInstance",
                            "name": "cluster",
                            "uid": ingress_owner,
                        }]
                    },
                    "spec": {}
                });
                (200, document.to_string())
            } else {
                (200, "[]".to_string())
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(document.into_bytes()))
                    .expect("valid mock response"),
            )
        }
    });
    (kube::Client::new(service, "stardelt"), requests)
}

/// The paths a request log holds for `method`, in order.
fn paths_of(requests: &Recorded, method: &str) -> Vec<String> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(recorded, _, _)| recorded == method)
        .map(|(_, path, _)| path.clone())
        .collect()
}

#[tokio::test]
async fn gateway_mode_keeps_the_ingresses_while_a_route_is_not_accepted() {
    let (client, requests) = route_client(&["nova", "keycloak"], &owner().uid);
    let status = ensure_ingress(
        &context(client),
        &platform_with_gateway(Some(("platform", None)), true, false),
        &owner(),
    )
    .await
    .expect("a status");
    let message = status.message.clone().expect("a message");
    assert!(status.ready, "{status:?}");
    assert!(message.contains("keeping the old Ingress"), "{message}");
    assert!(message.contains("not accepted: trino"), "{message}");
    assert!(
        paths_of(&requests, "DELETE").is_empty(),
        "no Ingress may be removed while a route is not accepted: {:?}",
        paths_of(&requests, "DELETE")
    );
}

#[tokio::test]
async fn gateway_mode_removes_the_superseded_ingresses_once_every_route_is_accepted() {
    let (client, requests) = route_client(&["nova", "trino", "keycloak"], &owner().uid);
    let status = ensure_ingress(
        &context(client),
        &platform_with_gateway(Some(("platform", None)), true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: HTTPRoute nova, trino, keycloak; removed Ingress nova, trino, keycloak")
    );
    assert_eq!(
        paths_of(&requests, "DELETE"),
        [
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/nova",
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/trino",
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/keycloak",
        ]
        .map(str::to_string)
    );
}

#[tokio::test]
async fn gateway_mode_removes_no_ingress_of_another_instance() {
    let (client, requests) = route_client(
        &["nova", "trino", "keycloak"],
        "00000000-0000-4000-8000-0000000000ff",
    );
    let status = ensure_ingress(
        &context(client),
        &platform_with_gateway(Some(("platform", None)), true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: HTTPRoute nova, trino, keycloak")
    );
    assert!(
        paths_of(&requests, "DELETE").is_empty(),
        "an Ingress of another instance is not ours to delete: {:?}",
        paths_of(&requests, "DELETE")
    );
}

#[tokio::test]
async fn ingress_mode_removes_the_http_routes_of_the_previous_gateway_mode() {
    let (client, requests) = route_client(&[], &owner().uid);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("platform", true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: nova, trino, keycloak; removed HTTPRoute nova, trino, keycloak")
    );
    assert_eq!(
        paths_of(&requests, "DELETE"),
        [
            "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/nova",
            "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/trino",
            "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/keycloak",
        ]
        .map(str::to_string)
    );
}

#[tokio::test]
async fn ingress_mode_removes_no_http_route_of_another_instance() {
    let (client, requests) = route_client(&[], "00000000-0000-4000-8000-0000000000ff");
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("platform", true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: nova, trino, keycloak")
    );
    assert!(
        paths_of(&requests, "DELETE").is_empty(),
        "a route of another instance is not ours to delete: {:?}",
        paths_of(&requests, "DELETE")
    );
}

#[tokio::test]
async fn without_the_lakehouse_pillar_nova_gets_no_ingress() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("platform", false, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.message.as_deref(), Some("applied: keycloak"));
    assert_eq!(applied_paths(&requests), [format!("{INGRESSES}/keycloak")]);
}

#[tokio::test]
async fn without_platform_identity_only_nova_gets_an_ingress() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("none", true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.message.as_deref(), Some("applied: nova"));
    assert_eq!(applied_paths(&requests), [format!("{INGRESSES}/nova")]);
}

#[tokio::test]
async fn ingress_with_nothing_to_publish_says_so_and_applies_nothing() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_ingress("none", false, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("nothing to publish: ingress needs baseDomain and an application that has a host")
    );
    assert!(applied_paths(&requests).is_empty());
}

#[tokio::test]
async fn ingress_publishes_airflow_and_jupyterhub_with_their_pillars() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_apps(true, true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: nova, airflow, jupyterhub")
    );
    assert_eq!(
        applied_paths(&requests),
        vec![
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/nova".to_string(),
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/airflow".to_string(),
            "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/jupyterhub".to_string(),
        ]
    );
}

fn platform_with_dashboards_ingress(dashboards: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "baseDomain": "example.com",
            "dryRun": dry_run,
            "identity": { "mode": "none" },
            "pillars": { "lakehouse": true, "dashboards": dashboards },
            "ingress": { "enabled": true, "className": "traefik" },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

#[tokio::test]
async fn ingress_publishes_superset_with_the_dashboards_pillar() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_dashboards_ingress(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.message.as_deref(), Some("applied: nova, superset"));
    assert_eq!(
        applied_paths(&requests),
        vec![format!("{INGRESSES}/nova"), format!("{INGRESSES}/superset"),]
    );
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_ingress(
        &context(client),
        &platform_with_dashboards_ingress(false, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert_eq!(status.message.as_deref(), Some("applied: nova"));
    assert_eq!(applied_paths(&requests), vec![format!("{INGRESSES}/nova")]);
}

#[tokio::test]
async fn the_airflow_secrets_are_created_once_and_the_fernet_key_has_its_format() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("none", false);
    let status =
        ensure_generated_secrets(&ctx, &spec, "airflow-secrets", &crate::airflow::SECRETS).await;
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "airflow-secrets");
    assert_eq!(status.message.as_deref(), Some("ready: created 5 / kept 0"));
    assert_eq!(patch_count(&requests), 5);
    let fernet = applied_secret(&requests, "airflow-fernet-key");
    let value = fernet["data"]["fernet-key"].as_str().expect("a key");
    // 44 characters of url-safe base64, stored base64 again: 60 characters, one padding sign.
    assert_eq!(value.len(), 60);
    assert!(value.ends_with('='));
    let webserver = applied_secret(&requests, "airflow-webserver-key");
    assert_base64_of_48_bytes(
        webserver["data"]["webserver-secret-key"]
            .as_str()
            .expect("a key"),
    );
    assert_base64_of_48_bytes(webserver["data"]["api-secret-key"].as_str().expect("a key"));
    let nova_api = applied_secret(&requests, "airflow-nova-api");
    assert_eq!(
        nova_api["data"]["username"], "bm92YS1hcGk=",
        "base64 of nova-api"
    );

    // A second reconcile reads the stored Secrets and rewrites nothing.
    let before = store.lock().expect("store poisoned").clone();
    let again =
        ensure_generated_secrets(&ctx, &spec, "airflow-secrets", &crate::airflow::SECRETS).await;
    assert_eq!(again.message.as_deref(), Some("ready: created 0 / kept 5"));
    assert_eq!(patch_count(&requests), 5, "a reconcile may not write");
    assert_eq!(*store.lock().expect("store poisoned"), before);
}

#[tokio::test]
async fn an_airflow_secret_that_lacks_its_fernet_key_gets_one_and_keeps_its_other_keys() {
    let initial = BTreeMap::from([(
        "airflow-fernet-key".to_string(),
        secret_object("airflow-fernet-key", &[("other", "b2xk")]),
    )]);
    let (client, store, _requests) = identity_client(initial);
    let status = ensure_generated_secrets(
        &context(client),
        &platform("none", false),
        "airflow-secrets",
        &crate::airflow::SECRETS[..1],
    )
    .await;
    assert!(status.ready, "{status:?}");
    let store = store.lock().expect("store poisoned");
    let data = store["airflow-fernet-key"]["data"]
        .as_object()
        .expect("data");
    assert_eq!(data["other"], "b2xk", "an existing key is untouched");
    assert_eq!(data["fernet-key"].as_str().expect("a key").len(), 60);
}

fn platform_with_pipelines(pipelines: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "dryRun": dry_run,
            "pillars": { "pipelines": pipelines },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

fn platform_with_dashboards(dashboards: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "dryRun": dry_run,
            "pillars": { "dashboards": dashboards },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

fn platform_with_apps(pipelines: bool, notebooks: bool, dry_run: bool) -> PlatformInstanceSpec {
    let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "namespace": "stardelt",
            "baseDomain": "example.com",
            "dryRun": dry_run,
            "identity": { "mode": "none" },
            "pillars": { "lakehouse": true, "pipelines": pipelines, "notebooks": notebooks },
            "ingress": { "enabled": true, "className": "traefik" },
        }
    }))
    .expect("deserialize PlatformInstance");
    instance.spec
}

#[tokio::test]
async fn the_airflow_steps_exist_only_with_the_pipelines_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform_with_pipelines(false, false);
    assert!(ensure_airflow_secrets(&ctx, &spec).await.is_none());
    assert!(ensure_airflow_rbac(&ctx, &spec, &owner()).await.is_none());
    assert!(
        ensure_airflow_group_roles(&ctx, &spec, &owner())
            .await
            .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn airflow_secrets_are_created_for_the_pipelines_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let status = ensure_airflow_secrets(&context(client), &platform_with_pipelines(true, false))
        .await
        .expect("a status");
    assert_eq!(status.name, "airflow-secrets");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("ready: created 5 / kept 0"));
    assert_eq!(patch_count(&requests), 5);
}

#[tokio::test]
async fn superset_secrets_exist_only_with_the_dashboards_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    assert!(
        ensure_superset_secrets(&context(client), &platform_with_dashboards(false, false))
            .await
            .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn superset_secrets_are_created_for_the_dashboards_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let status = ensure_superset_secrets(&context(client), &platform_with_dashboards(true, false))
        .await
        .expect("a status");
    assert_eq!(status.name, "superset-secrets");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("ready: created 3 / kept 0"));
    assert_eq!(patch_count(&requests), 3);
}

#[tokio::test]
async fn pg_dumps_follow_the_two_pillars() {
    let (client, _requests) = keycloak_client(&[], None);
    let ctx = context(client);
    assert!(
        ensure_pg_dumps(&ctx, &platform_with_dashboards(false, false), &owner())
            .await
            .is_none()
    );
    let (client, requests) = keycloak_client(&[], None);
    let mut spec = platform_with_apps(false, false, false);
    spec.pillars.dashboards = true;
    let status = ensure_pg_dumps(&context(client), &spec, &owner())
        .await
        .expect("a status");
    assert_eq!(status.message.as_deref(), Some("applied: superset-pg-dump"));
    assert!(status.ready, "{status:?}");
    assert_eq!(
        applied_paths(&requests),
        vec!["/apis/batch/v1/namespaces/stardelt/cronjobs/superset-pg-dump".to_string()]
    );
    let (client, requests) = keycloak_client(&[], None);
    let mut spec = platform_with_apps(true, false, false);
    spec.pillars.dashboards = true;
    let status = ensure_pg_dumps(&context(client), &spec, &owner())
        .await
        .expect("a status");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: superset-pg-dump, airflow-pg-dump")
    );
    assert!(status.ready, "{status:?}");
    assert_eq!(
        applied_paths(&requests),
        vec![
            "/apis/batch/v1/namespaces/stardelt/cronjobs/superset-pg-dump".to_string(),
            "/apis/batch/v1/namespaces/stardelt/cronjobs/airflow-pg-dump".to_string(),
        ]
    );
}

#[tokio::test]
async fn pg_dumps_dry_run_applies_with_dry_run_and_writes_nothing() {
    let (client, _requests) = keycloak_client(&[], None);
    let mut spec = platform_with_apps(true, false, true);
    spec.pillars.dashboards = true;
    let status = ensure_pg_dumps(&context(client), &spec, &owner())
        .await
        .expect("a status");
    assert!(
        status
            .message
            .as_deref()
            .unwrap()
            .starts_with("planned (dry-run):")
    );
    assert!(!status.ready);
}

#[tokio::test]
async fn superset_rbac_and_group_roles_exist_only_with_the_dashboards_pillar() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform_with_dashboards(false, false);
    assert!(ensure_superset_rbac(&ctx, &spec, &owner()).await.is_none());
    assert!(
        ensure_superset_group_roles(&ctx, &spec, &owner())
            .await
            .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn superset_rbac_applies_the_service_account_role_and_binding() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_superset_rbac(
        &context(client),
        &platform_with_dashboards(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "superset-rbac");
    assert_eq!(status.message.as_deref(), Some("applied: superset-rbac"));
    let core = "/api/v1/namespaces/stardelt";
    let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
    assert_eq!(
        applied_paths(&requests),
        [
            format!("{core}/serviceaccounts/superset"),
            format!("{rbac}/roles/superset-group-roles"),
            format!("{rbac}/rolebindings/superset-group-roles"),
        ]
    );
}

#[tokio::test]
async fn superset_group_roles_applies_the_config_map_and_cron_job() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_superset_group_roles(
        &context(client),
        &platform_with_dashboards(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: superset-group-roles")
    );
    let core = "/api/v1/namespaces/stardelt";
    let batch = "/apis/batch/v1/namespaces/stardelt";
    assert_eq!(
        applied_paths(&requests),
        [
            format!("{core}/configmaps/superset-group-roles"),
            format!("{batch}/cronjobs/superset-group-roles"),
        ]
    );
}

#[tokio::test]
async fn superset_group_roles_dry_run_says_planned_and_is_not_ready() {
    let (client, _requests) = keycloak_client(&[], None);
    let status = ensure_superset_group_roles(
        &context(client),
        &platform_with_dashboards(true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): ConfigMap and CronJob superset-group-roles")
    );
}

#[tokio::test]
async fn airflow_rbac_applies_the_role_then_its_binding() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_airflow_rbac(
        &context(client),
        &platform_with_pipelines(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.name, "airflow-rbac");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: airflow-pipeline-reader")
    );
    let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
    assert_eq!(
        applied_paths(&requests),
        [
            format!("{rbac}/roles/airflow-pipeline-reader"),
            format!("{rbac}/rolebindings/airflow-pipeline-reader"),
        ]
    );
}

#[tokio::test]
async fn airflow_rbac_dry_run_says_planned_and_is_not_ready() {
    let (client, _requests) = keycloak_client(&[], None);
    let status = ensure_airflow_rbac(
        &context(client),
        &platform_with_pipelines(true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Role and RoleBinding airflow-pipeline-reader")
    );
}

#[tokio::test]
async fn airflow_group_roles_applies_the_service_account_config_map_binding_and_job() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_airflow_group_roles(
        &context(client),
        &platform_with_pipelines(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: airflow-group-roles")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/api/v1/namespaces/stardelt/serviceaccounts/airflow-group-roles",
            "/api/v1/namespaces/stardelt/configmaps/airflow-group-roles",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt/rolebindings/airflow-group-roles",
            "/apis/batch/v1/namespaces/stardelt/cronjobs/airflow-group-roles",
        ]
    );
}

#[tokio::test]
async fn a_pinned_airflow_override_reaches_the_group_roles_cron_job() {
    let pinned = "ghcr.io/stardelt/airflow:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_airflow_group_roles_with_lookup(
        &context(client),
        &platform_with_pipelines(true, false),
        &owner(),
        |_| Some(pinned.to_string()),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    let requests = requests.lock().expect("requests poisoned");
    let cron_job = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/cronjobs/airflow-group-roles"))
        .expect("the CronJob");
    let body: serde_json::Value = serde_json::from_str(&cron_job.2).expect("JSON body");
    assert_eq!(
        body["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["image"],
        serde_json::json!(pinned)
    );
}

#[tokio::test]
async fn airflow_group_roles_dry_run_says_planned_and_is_not_ready() {
    let (client, _requests) = keycloak_client(&[], None);
    let status = ensure_airflow_group_roles(
        &context(client),
        &platform_with_pipelines(true, true),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some(
            "planned (dry-run): ServiceAccount, ConfigMap, RoleBinding and CronJob airflow-group-roles"
        )
    );
}

#[tokio::test]
async fn nova_waits_for_the_airflow_service_user_password_only_with_the_pipelines_pillar() {
    // Everything else exists; only the Airflow password Secret is missing.
    let (client, requests) = keycloak_client(&["airflow-nova-api"], None);
    let with = platform_with_pipelines(true, false);
    let status = ensure_nova(&context(client), &with, &owner())
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for secrets: airflow-nova-api")
    );
    assert!(applied_paths(&requests).is_empty());

    let (client, requests) = keycloak_client(&["airflow-nova-api"], Some(1));
    let without = platform_with_lakehouse(true, false);
    let status = ensure_nova(&context(client), &without, &owner())
        .await
        .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(applied_paths(&requests).len(), 22);
}

#[tokio::test]
async fn nova_points_at_airflow_when_the_pipelines_pillar_is_on() {
    let (client, requests) = keycloak_client(&[], Some(1));
    let status = ensure_nova(
        &context(client),
        &platform_with_pipelines(true, false),
        &owner(),
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    let requests = requests.lock().expect("requests poisoned");
    let deployment = requests
        .iter()
        .find(|(_, path, _)| path.ends_with("/deployments/nova"))
        .expect("the Deployment");
    let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
    let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
        .as_array()
        .expect("env");
    let names: Vec<&str> = env.iter().filter_map(|e| e["name"].as_str()).collect();
    assert!(names.contains(&"NOVA_AIRFLOW_URL"), "{names:?}");
    assert!(names.contains(&"NOVA_AIRFLOW_PASSWORD"), "{names:?}");
}

fn lakehouse_with_storage(storage: &str, dry_run: bool) -> Lakehouse {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
        "spec": { "dryRun": dry_run, "storage": { "implementation": storage } }
    }))
    .expect("deserialize Lakehouse")
}

#[tokio::test]
async fn no_notebooks_bucket_is_made_in_an_object_store_of_your_own() {
    let (client, requests) = mock_client(true);
    let status = ensure_notebooks_bucket(
        &context(client),
        &lakehouse_with_storage("byoS3", false),
        "data",
        &[],
    )
    .await;
    assert!(status.is_none());
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_notebooks_bucket_waits_for_the_object_store_secret_and_applies_nothing() {
    let (client, requests) = mock_client(false);
    let status = ensure_notebooks_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert_eq!(status.name, "notebooks-bucket");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for Secret stardelt-s3-creds")
    );
    assert_eq!(patch_count(&requests), 0);
}

#[tokio::test]
async fn the_notebooks_bucket_job_is_applied_once_the_secret_exists() {
    let (client, requests) = mock_client(true);
    let status = ensure_notebooks_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("the bucket Job is running"));
    let name = notebooks_bucket_job_name(&s3_endpoint("data"));
    assert_eq!(
        applied_paths(&requests),
        [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
    );
}

#[tokio::test]
async fn a_finished_notebooks_bucket_job_is_remembered_and_not_applied_again() {
    let name = notebooks_bucket_job_name(&s3_endpoint("data"));
    let previous = [ComponentStatus {
        name: "notebooks-bucket".into(),
        ready: true,
        message: None,
        applied_hash: Some(name.clone()),
    }];
    let (client, requests) = mock_client(true);
    let status = ensure_notebooks_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &previous,
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.applied_hash.as_deref(), Some(name.as_str()));
    assert_eq!(patch_count(&requests), 0);
}

#[tokio::test]
async fn no_volumes_bucket_is_made_in_an_object_store_of_your_own() {
    let (client, requests) = mock_client(true);
    let status = ensure_volumes_bucket(
        &context(client),
        &lakehouse_with_storage("byoS3", false),
        "data",
        &[],
    )
    .await;
    assert!(status.is_none());
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_volumes_bucket_job_is_applied_once_the_secret_exists() {
    let (client, requests) = mock_client(true);
    let status = ensure_volumes_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("the bucket Job is running"));
    let name = volumes_bucket_job_name(&s3_endpoint("data"));
    assert_eq!(
        applied_paths(&requests),
        [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
    );
}

#[tokio::test]
async fn a_finished_volumes_bucket_job_is_remembered_and_not_applied_again() {
    let name = volumes_bucket_job_name(&s3_endpoint("data"));
    let previous = [ComponentStatus {
        name: "volumes-bucket".into(),
        ready: true,
        message: None,
        applied_hash: Some(name.clone()),
    }];
    let (client, requests) = mock_client(true);
    let status = ensure_volumes_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &previous,
    )
    .await
    .expect("a status");
    assert!(status.ready, "{status:?}");
    assert_eq!(status.applied_hash.as_deref(), Some(name.as_str()));
    assert_eq!(patch_count(&requests), 0);
}

#[tokio::test]
async fn the_notebooks_bucket_dry_run_plans_and_touches_nothing() {
    let (client, requests) = mock_client(true);
    let status = ensure_notebooks_bucket(
        &context(client),
        &lakehouse_with_storage("seaweedfs", true),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_archive_is_applied_once_the_s3_secret_exists() {
    let (client, requests) = mock_client(true);
    let status = ensure_archive(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("the archive bucket Job is running")
    );
    let name = archive_bucket_job_name(&s3_endpoint("data"));
    assert_eq!(
        applied_paths(&requests),
        [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
    );
}

#[tokio::test]
async fn the_archive_waits_for_the_bucket_job_before_the_cron_job() {
    let (client, requests) = mock_client(true);
    let status = ensure_archive(
        &context(client),
        &lakehouse_with_storage("seaweedfs", false),
        "data",
        &[],
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("the archive bucket Job is running")
    );
    let name = archive_bucket_job_name(&s3_endpoint("data"));
    let paths = applied_paths(&requests);
    assert!(paths.contains(&format!("/apis/batch/v1/namespaces/data/jobs/{name}")));
    assert!(
        !paths
            .iter()
            .any(|p| p.contains("/cronjobs/lakehouse-backup"))
    );
}

#[tokio::test]
async fn the_archive_is_absent_without_the_seaweedfs_store() {
    let (client, requests) = mock_client(true);
    let status = ensure_archive(
        &context(client),
        &lakehouse_with_storage("byoS3", false),
        "data",
        &[],
    )
    .await;
    assert!(status.is_none());
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn catalog_database_applies_the_cluster_then_its_daily_backup() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_catalog_database(&context(client), &lakehouse(), "stardelt").await;
    assert_eq!(status.name, "catalog-database");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for the database to become Ready")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg",
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/lakekeeper-pg-daily",
        ]
    );
}

#[tokio::test]
async fn catalog_database_dry_run_plans_only_the_cluster() {
    let mut lh = lakehouse();
    lh.spec.dry_run = true;
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_catalog_database(&context(client), &lh, "stardelt").await;
    assert_eq!(status.name, "catalog-database");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): Cluster lakekeeper-pg")
    );
    assert_eq!(
        applied_paths(&requests),
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg"]
    );
}

#[tokio::test]
async fn the_openfga_database_applies_its_cluster_and_backup() {
    let (client, requests) = keycloak_client(&[], None);
    let lh = lakehouse();
    let status = ensure_openfga_database(&context(client), &lh, "stardelt").await;
    assert_eq!(status.name, "openfga-database");
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/openfga-pg",
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/openfga-pg-daily",
        ]
    );
}

#[tokio::test]
async fn the_openfga_database_dry_run_plans_only_the_cluster() {
    let (client, requests) = keycloak_client(&[], None);
    let mut lh = lakehouse();
    lh.spec.dry_run = true;
    let status = ensure_openfga_database(&context(client), &lh, "stardelt").await;
    assert_eq!(status.name, "openfga-database");
    assert!(!status.ready);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .starts_with("planned (dry-run):")
    );
    assert_eq!(
        applied_paths(&requests),
        ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/openfga-pg"]
    );
}

#[tokio::test]
async fn access_sync_waits_for_its_catalog_client() {
    let (client, _store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_access_sync(&ctx, &spec, &owner())
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("waiting for Secret sp-catalog-operator")
    );
    assert_eq!(patch_count(&_requests), 0);
}

#[tokio::test]
async fn access_sync_applies_the_role_twins_and_the_cron_job() {
    let (client, store, requests) = identity_client(BTreeMap::new());
    {
        let mut s = store.lock().expect("store poisoned");
        s.insert(
                "sp-catalog-operator".to_string(),
                serde_json::json!({"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-catalog-operator"}}),
            );
    }
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_access_sync(&ctx, &spec, &owner())
        .await
        .expect("a status");
    assert!(status.ready);
    let paths = applied_paths(&requests);
    assert_eq!(paths.len(), 8);
    for (p, suffix) in paths.iter().zip([
        "/serviceaccounts/access-sync",
        "/configmaps/access-sync",
        "/roles/access-sync",
        "/rolebindings/access-sync",
        "/api/v1/namespaces/stardelt-compute",
        "/roles/access-sync",
        "/rolebindings/access-sync",
        "/cronjobs/access-sync",
    ]) {
        assert!(p.ends_with(suffix), "{p}");
    }
    assert!(paths[3].contains("/namespaces/stardelt/"), "{}", paths[3]);
    assert!(
        paths[5].contains("/namespaces/stardelt-compute/"),
        "{}",
        paths[5]
    );
    assert!(
        paths[6].contains("/namespaces/stardelt-compute/"),
        "{}",
        paths[6]
    );
    // The compute twin's subject must stay the platform ServiceAccount.
    let reqs = requests.lock().expect("requests poisoned");
    let bindings: Vec<_> = reqs
        .iter()
        .filter(|(_, p, _)| p.contains("/rolebindings/access-sync"))
        .cloned()
        .collect();
    assert_eq!(bindings.len(), 2);
    let compute_body: serde_json::Value = serde_json::from_str(&bindings[1].2).expect("json");
    assert_eq!(compute_body["metadata"]["namespace"], "stardelt-compute");
    assert_eq!(compute_body["subjects"][0]["namespace"], "stardelt");
    // The compute Role reads ServiceAccounts and nothing else.
    let (_, _, role) = reqs
        .iter()
        .find(|(m, p, _)| {
            m == "PATCH" && p.contains("/namespaces/stardelt-compute/roles/access-sync")
        })
        .expect("the compute Role");
    let role: serde_json::Value = serde_json::from_str(role).expect("json");
    assert_eq!(
        role["rules"],
        json!([{"apiGroups": [""], "resources": ["serviceaccounts"], "verbs": ["get"]}])
    );
}

#[tokio::test]
async fn the_access_sync_cron_job_carries_the_platform_instance_owner_reference() {
    let (client, requests) = keycloak_client(&[], None);
    let status = ensure_access_sync(&context(client), &platform("platform", false), &owner())
        .await
        .expect("a status");
    assert_eq!(status.name, "access-sync");
    let requests = requests.lock().expect("requests poisoned");
    let (_, _, body) = requests
        .iter()
        .find(|(method, path, _)| method == "PATCH" && path.ends_with("/cronjobs/access-sync"))
        .expect("the CronJob is applied");
    let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
    let reference = &body["metadata"]["ownerReferences"][0];
    assert_eq!(reference["kind"], json!("PlatformInstance"));
    assert_eq!(reference["name"], json!("cluster"));
    assert_eq!(reference["controller"], json!(true));
}

#[tokio::test]
async fn trino_config_maps_are_created_only_when_absent() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client.clone());
    let spec = platform("platform", false);
    let status = ensure_trino_config_maps(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.message.as_deref(), Some("created 2 / kept 0"));
    let count_before = patch_count(&requests);
    assert!(count_before >= 2);

    // second call with objects now in store
    let ctx2 = context(client);
    let status2 = ensure_trino_config_maps(&ctx2, &spec)
        .await
        .expect("a status");
    assert!(status2.ready);
    assert_eq!(status2.message.as_deref(), Some("created 0 / kept 2"));
    assert_eq!(patch_count(&requests), count_before);
}

#[tokio::test]
async fn trino_config_maps_exist_with_an_external_identity_provider() {
    let (client, _store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("external", false);
    let status = ensure_trino_config_maps(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready);
}

#[tokio::test]
async fn access_sync_is_absent_without_the_platform_identity() {
    let (client, _store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("external", false);
    assert!(ensure_access_sync(&ctx, &spec, &owner()).await.is_none());
}

#[tokio::test]
async fn trino_tls_creates_the_anchor_once_identity_is_platform() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_trino_tls(&ctx, &spec).await.expect("a status");
    assert!(status.ready);
    let paths = applied_paths(&requests);
    let cert_paths: Vec<String> = paths
        .into_iter()
        .filter(|p| p.contains("/apis/cert-manager.io/v1/"))
        .collect();
    assert_eq!(cert_paths.len(), 4);
    assert!(cert_paths[0].contains("/issuers/"));
    assert!(cert_paths[1].contains("/certificates/"));
    assert!(cert_paths[2].contains("/issuers/"));
    assert!(cert_paths[3].contains("/certificates/"));
    let reqs = requests.lock().expect("requests poisoned");
    let cert_reqs: Vec<_> = reqs
        .iter()
        .filter(|(_, p, _)| p.contains("/apis/cert-manager.io/v1/"))
        .cloned()
        .collect();
    let kinds: Vec<String> = (0..4)
        .map(|i| {
            let body: serde_json::Value = serde_json::from_str(&cert_reqs[i].2).expect("json");
            body["kind"].as_str().unwrap_or("").to_string()
        })
        .collect();
    assert_eq!(
        kinds,
        vec!["Issuer", "Certificate", "Issuer", "Certificate"]
    );
    let coord: serde_json::Value = serde_json::from_str(&cert_reqs[3].2).expect("json");
    assert_eq!(
        coord["spec"]["keystores"]["pkcs12"]["passwordSecretRef"]["name"],
        "trino-tls-keystore"
    );
    let dns = coord["spec"]["dnsNames"].as_array().expect("dnsNames");
    assert_eq!(dns.len(), 4);
}

#[tokio::test]
async fn trino_tls_is_skipped_without_an_identity_provider() {
    let (client, _store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("none", false);
    assert!(ensure_trino_tls(&ctx, &spec).await.is_none());
}

#[tokio::test]
async fn trino_tls_is_created_for_an_external_identity_provider() {
    let (client, _store, requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("external", false);
    let status = ensure_trino_tls(&ctx, &spec).await.expect("a status");
    assert!(status.ready);
    let cert_paths: Vec<String> = applied_paths(&requests)
        .into_iter()
        .filter(|p| p.contains("/apis/cert-manager.io/v1/"))
        .collect();
    assert_eq!(cert_paths.len(), 4);
}

#[tokio::test]
async fn trino_auth_secrets_are_created_once() {
    let (client, store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_trino_auth_secrets(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "trino-auth-secrets");
    let store = store.lock().expect("store poisoned");
    let internal = store
        .get("trino-internal-secret")
        .expect("trino-internal-secret");
    assert!(
        internal
            .get("data")
            .and_then(|d| d.get("shared-secret"))
            .is_some()
    );
    let trino_pwd = store.get("trino-password-db").expect("trino-password-db");
    if let Some(s) = trino_pwd
        .get("stringData")
        .and_then(|d| d.get("password.db"))
        .and_then(|v| v.as_str())
    {
        assert!(s.starts_with("superset:$2y$"));
        assert!(s.contains("$10$"));
    } else if let Some(s) = trino_pwd
        .get("data")
        .and_then(|d| d.get("password.db"))
        .and_then(|v| v.as_str())
    {
        assert!(s.contains("$2") || s.starts_with("c3Vw"));
    } else {
        panic!("password.db not found");
    }
}

#[tokio::test]
async fn trino_auth_secrets_complete_an_existing_password_secret() {
    let mut initial = BTreeMap::new();
    initial.insert(
        "trino-password-db".to_string(),
        serde_json::json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": { "name": "trino-password-db" },
            "stringData": { "password": "s3cret" },
            "data": {}
        }),
    );
    let (client, _store, requests) = identity_client(initial);
    let ctx = context(client);
    let spec = platform("platform", false);
    let status = ensure_trino_auth_secrets(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.message.as_deref(), Some("added password.db"));
    let reqs = requests.lock().expect("requests poisoned");
    let patch_reqs: Vec<_> = reqs
        .iter()
        .filter(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/secrets/trino-password-db")
        })
        .collect();
    assert_eq!(patch_reqs.len(), 1);
    let body: serde_json::Value = serde_json::from_str(&patch_reqs[0].2).expect("JSON body");
    assert!(body.get("data").is_none());
    assert_eq!(
        body["stringData"]
            .as_object()
            .unwrap()
            .keys()
            .collect::<Vec<_>>(),
        vec!["password.db"]
    );
}

#[tokio::test]
async fn trino_auth_secrets_are_skipped_without_an_identity_provider() {
    let (client, _store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("none", false);
    assert!(ensure_trino_auth_secrets(&ctx, &spec).await.is_none());
}

#[tokio::test]
async fn trino_auth_secrets_are_created_for_an_external_identity_provider() {
    let (client, store, _requests) = identity_client(BTreeMap::new());
    let ctx = context(client);
    let spec = platform("external", false);
    let status = ensure_trino_auth_secrets(&ctx, &spec)
        .await
        .expect("a status");
    assert!(status.ready);
    let store = store.lock().expect("store poisoned");
    assert!(store.get("trino-internal-secret").is_some());
    assert!(store.get("trino-password-db").is_some());
}

#[tokio::test]
async fn the_catalog_network_policy_exists_only_for_lakekeeper() {
    let (client, requests) = mock_client(false);
    let status = ensure_lakekeeper_network_policy(&context(client), &lakehouse(), "data")
        .await
        .expect("a status");
    assert_eq!(status.name, "lakekeeper-network-policy");
    let paths = applied_paths(&requests);
    assert_eq!(
        paths.last().cloned().unwrap_or_default(),
        "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/lakekeeper-ingress"
    );

    let lh_polaris: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
        "spec": {
            "dryRun": false,
            "catalog": { "implementation": "polaris" }
        }
    }))
    .expect("deserialize Lakehouse");
    let (client2, requests2) = mock_client(false);
    let status2 = ensure_lakekeeper_network_policy(&context(client2), &lh_polaris, "data").await;
    assert!(status2.is_none());
    assert!(requests2.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_catalog_network_policy_dry_run_writes_nothing() {
    let mut lh = lakehouse();
    lh.spec.dry_run = true;
    let (client, _requests) = mock_client(false);
    let status = ensure_lakekeeper_network_policy(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicy lakekeeper-ingress")
    );
}

#[tokio::test]
async fn the_permission_store_network_policy_is_applied() {
    let (client, requests) = mock_client(false);
    let status = ensure_openfga_network_policy(&context(client), &lakehouse(), "data")
        .await
        .expect("a status");
    assert!(status.ready);
    let paths = applied_paths(&requests);
    assert_eq!(
        paths.last().cloned().unwrap_or_default(),
        "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openfga-ingress"
    );
}

#[tokio::test]
async fn the_catalog_database_network_policy_is_applied_for_lakekeeper_only() {
    let (client, requests) = mock_client(false);
    let status = ensure_lakekeeper_pg_network_policy(&context(client), &lakehouse(), "data")
        .await
        .expect("a status");
    assert_eq!(status.name, "lakekeeper-pg-network-policy");
    assert!(status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("applied: lakekeeper-pg-ingress")
    );
    let paths = applied_paths(&requests);
    assert_eq!(
        paths.last().cloned().unwrap_or_default(),
        "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/lakekeeper-pg-ingress"
    );

    let lh_polaris: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
        "spec": {
            "dryRun": false,
            "catalog": { "implementation": "polaris" }
        }
    }))
    .expect("deserialize Lakehouse");
    let (client2, requests2) = mock_client(false);
    let status2 = ensure_lakekeeper_pg_network_policy(&context(client2), &lh_polaris, "data").await;
    assert!(status2.is_none());
    assert!(requests2.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn the_catalog_database_network_policy_dry_run_writes_nothing() {
    let mut lh = lakehouse();
    lh.spec.dry_run = true;
    let (client, _requests) = mock_client(false);
    let status = ensure_lakekeeper_pg_network_policy(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicy lakekeeper-pg-ingress")
    );
}

#[tokio::test]
async fn the_permission_store_database_network_policy_is_applied() {
    let (client, requests) = mock_client(false);
    let status = ensure_openfga_pg_network_policy(&context(client), &lakehouse(), "data")
        .await
        .expect("a status");
    assert_eq!(status.name, "openfga-pg-network-policy");
    assert!(status.ready);
    let paths = applied_paths(&requests);
    assert_eq!(
        paths.last().cloned().unwrap_or_default(),
        "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openfga-pg-ingress"
    );
}

#[tokio::test]
async fn platform_cnpg_network_policies_exist_only_with_their_component() {
    let (client, requests) = mock_client(false);
    assert!(
        ensure_keycloak_pg_network_policy(
            &context(client.clone()),
            &platform("none", false),
            "stardelt"
        )
        .await
        .is_none()
    );
    assert!(
        ensure_nova_pg_network_policy(
            &context(client.clone()),
            &platform_with_lakehouse(false, false),
            "stardelt"
        )
        .await
        .is_none()
    );
    assert!(
        ensure_superset_pg_network_policy(
            &context(client.clone()),
            &platform_with_dashboards(false, false),
            "stardelt"
        )
        .await
        .is_none()
    );
    assert!(
        ensure_airflow_pg_network_policy(
            &context(client.clone()),
            &platform_with_pipelines(false, false),
            "stardelt"
        )
        .await
        .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn platform_cnpg_network_policies_are_applied_for_each_component() {
    let (client, requests) = mock_client(false);
    let keycloak = ensure_keycloak_pg_network_policy(
        &context(client.clone()),
        &platform("platform", false),
        "stardelt",
    )
    .await
    .expect("a status");
    assert_eq!(keycloak.name, "keycloak-pg-network-policy");
    assert_eq!(
        keycloak.message.as_deref(),
        Some("applied: keycloak-pg-ingress")
    );
    let nova = ensure_nova_pg_network_policy(
        &context(client.clone()),
        &platform_with_lakehouse(true, false),
        "stardelt",
    )
    .await
    .expect("a status");
    assert_eq!(nova.name, "nova-pg-network-policy");
    assert_eq!(nova.message.as_deref(), Some("applied: nova-pg-ingress"));
    let superset = ensure_superset_pg_network_policy(
        &context(client.clone()),
        &platform_with_dashboards(true, false),
        "stardelt",
    )
    .await
    .expect("a status");
    assert_eq!(superset.name, "superset-pg-network-policy");
    assert_eq!(
        superset.message.as_deref(),
        Some("applied: superset-pg-ingress")
    );
    let airflow = ensure_airflow_pg_network_policy(
        &context(client),
        &platform_with_pipelines(true, false),
        "stardelt",
    )
    .await
    .expect("a status");
    assert_eq!(airflow.name, "airflow-pg-network-policy");
    assert_eq!(
        airflow.message.as_deref(),
        Some("applied: airflow-pg-ingress")
    );
    let paths = applied_paths(&requests);
    for policy in [
        "keycloak-pg-ingress",
        "nova-pg-ingress",
        "superset-pg-ingress",
        "airflow-pg-ingress",
    ] {
        assert!(
            paths
                .iter()
                .any(|p| p.ends_with(&format!("/networkpolicies/{policy}"))),
            "{policy} not applied: {paths:?}"
        );
    }
}

#[tokio::test]
async fn trino_network_policies_exist_only_with_the_lakehouse_pillar() {
    let (client, requests) = mock_client(false);
    assert!(
        ensure_trino_network_policy(
            &context(client),
            &platform_with_lakehouse(false, false),
            "data",
        )
        .await
        .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn trino_network_policies_are_applied_with_the_controller_namespace() {
    let (client, requests) = mock_client(false);
    let mut spec = platform_with_lakehouse(true, false);
    spec.ingress.class_name = Some("traefik".to_string());
    let status = ensure_trino_network_policy(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "trino-network-policy");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: trino-coordinator-ingress, trino-worker-ingress")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/trino-coordinator-ingress"
                .to_string(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/trino-worker-ingress"
                .to_string(),
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let coordinator = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/trino-coordinator-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the coordinator NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(coordinator).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(
        body["spec"]["ingress"][0]["from"][1]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
        json!("traefik"),
        "effective_controller_namespace() must reach the coordinator policy"
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
    assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(8443));
    let worker = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/trino-worker-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the worker NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(worker).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(
        body["spec"]["podSelector"]["matchLabels"]["app.kubernetes.io/component"],
        json!("worker")
    );
    assert_eq!(
        body["spec"]["ingress"][0]["from"]
            .as_array()
            .expect("worker peers")
            .len(),
        1
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
}

#[tokio::test]
async fn trino_network_policies_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let status = ensure_trino_network_policy(
        &context(client),
        &platform_with_lakehouse(true, true),
        "data",
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicies trino-coordinator-ingress, trino-worker-ingress")
    );
}

#[tokio::test]
async fn superset_network_policies_exist_only_with_the_dashboards_pillar() {
    let (client, requests) = mock_client(false);
    assert!(
        ensure_superset_network_policy(
            &context(client),
            &platform_with_dashboards(false, false),
            "data",
        )
        .await
        .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn superset_network_policies_are_applied_with_the_controller_namespace() {
    let (client, requests) = mock_client(false);
    let mut spec = platform_with_dashboards(true, false);
    spec.ingress.class_name = Some("traefik".to_string());
    let status = ensure_superset_network_policy(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "superset-network-policy");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: superset-ingress, superset-redis-ingress")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/superset-ingress"
                .to_string(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/superset-redis-ingress"
                .to_string(),
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let ingress = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/superset-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the Superset ingress NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(ingress).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(
        body["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
        json!("traefik"),
        "effective_controller_namespace() must reach the Superset ingress policy"
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8088));
    let redis = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/superset-redis-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the Superset Redis NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(redis).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(
        body["spec"]["podSelector"]["matchLabels"]["app.kubernetes.io/name"],
        json!("redis")
    );
    assert_eq!(
        body["spec"]["ingress"][0]["from"]
            .as_array()
            .expect("redis peers")
            .len(),
        3
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(6379));
}

#[tokio::test]
async fn superset_network_policies_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let status = ensure_superset_network_policy(
        &context(client),
        &platform_with_dashboards(true, true),
        "data",
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicies superset-ingress, superset-redis-ingress")
    );
}

#[tokio::test]
async fn airflow_network_policies_exist_only_with_the_pipelines_pillar() {
    let (client, requests) = mock_client(false);
    assert!(
        ensure_airflow_network_policy(
            &context(client),
            &platform_with_pipelines(false, false),
            "data",
        )
        .await
        .is_none()
    );
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn airflow_network_policies_are_applied_with_the_controller_namespace() {
    let (client, requests) = mock_client(false);
    let mut spec = platform_with_pipelines(true, false);
    spec.ingress.class_name = Some("traefik".to_string());
    let status = ensure_airflow_network_policy(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "airflow-network-policy");
    assert_eq!(
        status.message.as_deref(),
        Some(
            "applied: airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress"
        )
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-api-server-ingress"
                .to_string(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-statsd-ingress"
                .to_string(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-triggerer-ingress"
                .to_string(),
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let ingress = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/airflow-api-server-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the Airflow API server NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(ingress).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(
        body["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
        json!("traefik"),
        "effective_controller_namespace() must reach the Airflow API server policy"
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
    let statsd = requests
        .iter()
        .find(|(method, path, _)| {
            method == "PATCH" && path.ends_with("/networkpolicies/airflow-statsd-ingress")
        })
        .map(|(_, _, body)| body)
        .expect("the Airflow statsd NetworkPolicy is applied");
    let body: serde_json::Value = serde_json::from_str(statsd).expect("JSON body");
    assert_eq!(
        body["spec"]["ingress"][0]["ports"][0]["protocol"],
        json!("UDP")
    );
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(9125));
    assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(9102));
}

#[tokio::test]
async fn airflow_network_policies_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let status = ensure_airflow_network_policy(
        &context(client),
        &platform_with_pipelines(true, true),
        "data",
    )
    .await
    .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some(
            "planned (dry-run): NetworkPolicies airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress"
        )
    );
}

#[tokio::test]
async fn openbao_network_policy_exists_only_for_mode_platform() {
    for mode in ["none", "external"] {
        let (client, requests) = mock_client(false);
        assert!(
            ensure_openbao_network_policy(&context(client), &platform(mode, false), "data")
                .await
                .is_none(),
            "{mode}"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "{mode} must not touch the cluster"
        );
    }
}

#[tokio::test]
async fn openbao_network_policy_is_applied_in_platform_mode() {
    let (client, requests) = mock_client(false);
    let status = ensure_openbao_network_policy(&context(client), &platform_store(), "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "openbao-network-policy");
    assert_eq!(status.message.as_deref(), Some("applied: openbao-ingress"));
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openbao-ingress"
                .to_string()
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let body: serde_json::Value = serde_json::from_str(&requests[0].2).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8200));
    assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(8201));
}

#[tokio::test]
async fn openbao_network_policy_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let mut spec = platform_store();
    spec.dry_run = true;
    let status = ensure_openbao_network_policy(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicy openbao-ingress")
    );
}

#[tokio::test]
async fn default_deny_ingress_is_applied() {
    let (client, requests) = mock_client(false);
    let status = ensure_default_deny_ingress(&context(client), &platform("none", false), "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "default-deny-ingress");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: default-deny-ingress")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/default-deny-ingress"
                .to_string()
        ]
    );
    let requests = requests.lock().expect("requests poisoned");
    let body: serde_json::Value = serde_json::from_str(&requests[0].2).expect("JSON body");
    assert_eq!(body["kind"], json!("NetworkPolicy"));
    assert_eq!(body["spec"]["podSelector"], json!({}));
    assert_eq!(body["spec"]["policyTypes"], json!(["Ingress"]));
    assert!(body["spec"].get("ingress").is_none());
}

#[tokio::test]
async fn default_deny_ingress_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let spec = platform("none", true);
    let status = ensure_default_deny_ingress(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(status.name, "default-deny-ingress");
    assert_eq!(
        status.message.as_deref(),
        Some("planned (dry-run): NetworkPolicy default-deny-ingress")
    );
}

#[tokio::test]
async fn control_plane_network_policies_apply_the_default_installation() {
    let (client, requests) = mock_client(false);
    let status =
        ensure_control_plane_network_policies(&context(client), &platform("none", false), "data")
            .await
            .expect("a status");
    assert!(status.ready);
    assert_eq!(status.name, "control-plane-network-policy");
    assert_eq!(
        status.message.as_deref(),
        Some("applied: cnpg-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress")
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/cnpg-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/stardelt-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/barman-cloud-ingress",
        ]
    );
}

#[tokio::test]
async fn control_plane_network_policies_follow_external_secrets_and_streaming() {
    let (client, requests) = mock_client(false);
    let mut spec = platform("none", false);
    spec.secrets.mode = SecretsMode::External;
    spec.pillars.streaming = true;
    let status = ensure_control_plane_network_policies(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some(
            "applied: cnpg-operator-ingress, external-secrets-ingress, spark-operator-ingress, strimzi-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress"
        )
    );
    assert_eq!(
        applied_paths(&requests),
        [
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/cnpg-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/external-secrets-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/spark-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/strimzi-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/stardelt-operator-ingress",
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/barman-cloud-ingress",
        ]
    );
}

#[tokio::test]
async fn control_plane_network_policies_dry_run_plans_only() {
    let (client, _requests) = mock_client(false);
    let spec = platform("none", true);
    let status = ensure_control_plane_network_policies(&context(client), &spec, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some(
            "planned (dry-run): NetworkPolicies cnpg-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress"
        )
    );
}

#[tokio::test]
async fn spark_is_not_applied_unless_compute_spark_is_enabled() {
    let (client, requests) = mock_client(true);
    let lh = lakehouse();
    assert!(ensure_spark(&context(client), &lh, "data").await.is_none());
    assert!(requests.lock().expect("requests poisoned").is_empty());
}

#[tokio::test]
async fn spark_applies_the_runtime_objects_and_no_shared_server() {
    let (client, requests) = mock_client(true);
    let mut lh = lakehouse();
    lh.spec.compute.spark.enabled = true;
    let status = ensure_spark(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert_eq!(status.name, "spark-connect");
    assert!(status.ready);
    let paths: Vec<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .map(|(_, path, _)| path.clone())
        .collect();
    let expected = [
        "/api/v1/namespaces/data-compute",
        "/apis/networking.k8s.io/v1/namespaces/data-compute/networkpolicies/compute-default",
        "/api/v1/namespaces/data-compute/serviceaccounts/spark-executor",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-stream-executor-pods",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-stream-configmaps",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-batch-executor-pods",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-batch-configmaps",
        // The compute namespace's copies (#1112 slice 4).
        "/api/v1/namespaces/data-compute/serviceaccounts/spark-batch-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-batch-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-batch-driver",
        "/api/v1/namespaces/data-compute/serviceaccounts/spark-stream-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-stream-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-stream-driver",
        "/api/v1/namespaces/data-compute/serviceaccounts/spark-confmap-janitor",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-confmap-janitor",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-confmap-janitor",
        "/api/v1/namespaces/data-compute/configmaps/spark-confmap-janitor",
        "/apis/batch/v1/namespaces/data-compute/cronjobs/spark-confmap-janitor",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-data-compute",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-data-compute",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-data-compute",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-data-compute",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/airflow-spark-submitter",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/airflow-spark-submitter",
    ];
    assert_eq!(paths, expected);
    let policy_body = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH"
                    && path
                        == "/apis/networking.k8s.io/v1/namespaces/data-compute/networkpolicies/compute-default"
            })
            .map(|(_, _, body)| body.clone())
            .expect("the compute-default policy PATCH body");
    assert!(policy_body.contains("10.43.0.1/32"), "{policy_body}");
    assert!(policy_body.contains("192.168.178.135/32"), "{policy_body}");
    assert!(policy_body.contains("\"port\":443"), "{policy_body}");
    assert!(policy_body.contains("\"port\":6443"), "{policy_body}");
    // The shared server's own objects and the front are not applied any more.
    for path in &paths {
        assert!(
            !path.ends_with("/deployments/spark-connect")
                && !path.ends_with("/services/spark-connect")
                && !path.contains("spark-connect-config")
                && !path.contains("spark-connect-executor-pods")
                && !path.contains("spark-connect-configmaps")
                && !path.contains("spark-connect-ingress")
                && !path.contains("spark-connect-auth"),
            "the shared server's object is still applied: {path}"
        );
    }
}

/// The slice-7 every-reconcile cleanup deletes the platform-namespace copies, 404-ignored:
/// the batch/stream/cluster drivers, the executor, the janitor, the Airflow submitter and
/// the four platform guard bindings (#3085 ruling on the #3475 risk reviews: the shared
/// `spark-cluster-driver` Role is a `pods: delete` hole on zero-SparkCluster upgrades).
#[tokio::test]
async fn spark_cleanup_deletes_the_platform_copies_including_cluster_driver() {
    let (client, requests) = mock_client(true);
    let mut lh = lakehouse();
    lh.spec.compute.spark.enabled = true;
    let status = ensure_spark(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(status.ready);
    let deletes: Vec<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "DELETE")
        .map(|(_, path, _)| path.clone())
        .collect();
    let expected = [
        // ServiceAccounts.
        "/api/v1/namespaces/data/serviceaccounts/spark-executor",
        "/api/v1/namespaces/data/serviceaccounts/spark-batch-driver",
        "/api/v1/namespaces/data/serviceaccounts/spark-stream-driver",
        "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver",
        "/api/v1/namespaces/data/serviceaccounts/spark-confmap-janitor",
        // Roles.
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-batch-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-stream-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-cluster-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-confmap-janitor",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/airflow-spark-submitter",
        // RoleBindings.
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-batch-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-stream-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-cluster-driver",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-confmap-janitor",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/airflow-spark-submitter",
        // The executor binding name, 404-ignored for pre-slice installs.
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-executor",
        // The four platform guard bindings, plus the cluster pair the pre-slice-7
        // installs applied, plus the four pre-#3085 unsuffixed bindings.
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-cluster-executor-pods-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-cluster-configmaps-data",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods",
        "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps",
    ];
    for path in expected {
        assert!(
            deletes.iter().any(|d| d == path),
            "the cleanup never deletes {path}; got: {deletes:?}"
        );
    }
    // The set is pinned: an extra DELETE of a shared policy or another instance's object
    // must fail the test, not slip through the "every expected path appears" loop
    // (#3502 re-review Medium).
    let mut unique = deletes.clone();
    unique.sort();
    unique.dedup();
    let mut want: Vec<String> = expected.iter().map(|path| (*path).to_string()).collect();
    want.sort();
    assert_eq!(
        unique, want,
        "the cleanup DELETE set is not exactly the platform copies"
    );
    // Nothing in the compute namespace is deleted: the runtime lives there.
    for path in &deletes {
        assert!(
            !path.contains("data-compute"),
            "the cleanup deletes a compute-namespace object: {path}"
        );
    }
}

/// Pre-slice-7 per-group driver identities are deleted even with zero SparkClusters: the
/// list is the only way to find `spark-cluster-driver-<group>` once no SparkCluster exists
/// to prune them, and the tightened gate FAILs on any `spark-` identity in the platform
/// namespace (#3502 re-review Medium). The name prefix is the scope, so an unlabeled
/// leftover is deleted too (the gate would FAIL on it otherwise), while an object outside
/// the prefix is untouched (#3502 re-review Low).
#[tokio::test]
async fn spark_cleanup_deletes_per_group_cluster_driver_leftovers() {
    let (client, requests) = mock_client_lists(
        true,
        r#"[
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-cluster-driver-trial","namespace":"data","labels":{"app.kubernetes.io/part-of":"stardelt"}}},
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-cluster-driver-unlabelled","namespace":"data"}},
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-operator-driver-foreign","namespace":"data"}}
            ]"#,
        r#"[
                {"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"spark-cluster-driver-trial","namespace":"data","labels":{"app.kubernetes.io/part-of":"stardelt"}},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"spark-cluster-driver"}}
            ]"#,
    );
    let mut lh = lakehouse();
    lh.spec.compute.spark.enabled = true;
    let status = ensure_spark(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(status.ready, "{:?}", status.message);
    let deletes: Vec<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "DELETE")
        .map(|(_, path, _)| path.clone())
        .collect();
    for path in [
        "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver-trial",
        "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver-unlabelled",
        "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-cluster-driver-trial",
    ] {
        assert!(
            deletes.iter().any(|d| d == path),
            "the per-group cleanup never deletes {path}; got: {deletes:?}"
        );
    }
    assert!(
        !deletes
            .iter()
            .any(|d| d.contains("spark-operator-driver-foreign")),
        "an object outside the cluster-driver prefix is deleted: {deletes:?}"
    );
}

/// A list the cleanup cannot read is reported, not silently skipped: the gate FAILs on the
/// leftover anyway, but the operator status must name the cause (#3502 re-review Medium).
#[tokio::test]
async fn spark_cleanup_reports_a_failed_platform_list() {
    let (client, _) = mock_client_answers(true, "[]", "[]", 500, 200);
    let mut lh = lakehouse();
    lh.spec.compute.spark.enabled = true;
    let status = ensure_spark(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    let message = status.message.unwrap_or_default();
    assert!(
        message.contains("boom"),
        "the list error is not reported: {message}"
    );
}

/// A 404 DELETE is the already-desired state; any other error must fail the step instead of
/// being swallowed by the `is_not_found` arm (#3502 re-review Medium).
#[tokio::test]
async fn spark_cleanup_ignores_a_404_delete_and_reports_other_errors() {
    for (code, ready) in [(404, true), (500, false)] {
        let (client, _) = mock_client_answers(true, "[]", "[]", 200, code);
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert_eq!(status.ready, ready, "DELETE {code}: {:?}", status.message);
        if !ready {
            assert!(
                status.message.unwrap_or_default().contains("boom"),
                "the delete error is not reported"
            );
        }
    }
}

/// `dryRun` plans without touching the cluster: the slice-7 cleanup must not DELETE
/// (#3502 re-review Low).
#[tokio::test]
async fn spark_cleanup_is_skipped_in_dry_run() {
    let (client, requests) = mock_client(true);
    let mut lh = lakehouse();
    lh.spec.compute.spark.enabled = true;
    lh.spec.dry_run = true;
    let status = ensure_spark(&context(client), &lh, "data")
        .await
        .expect("a status");
    assert!(!status.ready);
    assert!(
        status
            .message
            .unwrap_or_default()
            .contains("planned (dry-run)"),
        "the dry run did not report its plan"
    );
    let deletes = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|(method, _, _)| method == "DELETE")
        .count();
    assert_eq!(deletes, 0, "a dry run deleted an object");
}

#[tokio::test]
async fn the_store_is_initialised_once_and_kept_in_a_secret() {
    let (client, requests) = mock_store_client(
        r#"{"root_token":"s.roottoken","recovery_keys":["6162"],"recovery_keys_b64":["cmVjb3Zlcnk="]}"#,
    );
    let status = ensure_openbao_init(&context(client), &platform_store())
        .await
        .expect("platform mode runs the step");
    assert!(status.ready, "{:?}", status.message);
    let seen = requests.lock().expect("requests poisoned").clone();
    let post = seen
        .iter()
        .find(|(method, _, _)| method == "POST")
        .expect("the init POST");
    assert_eq!(
        post.1,
        "/api/v1/namespaces/stardelt/services/http:openbao:8200/proxy/v1/sys/init"
    );
    assert_eq!(
        post.2,
        r#"{"recovery_shares":1,"recovery_threshold":1,"secret_shares":0,"secret_threshold":0}"#
    );
    let patch = seen
        .iter()
        .find(|(method, _, _)| method == "PATCH")
        .expect("the Secret");
    assert_eq!(patch.1, "/api/v1/namespaces/stardelt/secrets/openbao-init");
    let document: serde_json::Value = serde_json::from_str(&patch.2).expect("JSON patch");
    // ByteString serializes as base64 of its bytes; recovery_key is the string
    // "cmVjb3Zlcnk=" stored as-is, so the JSON value is base64 of that string.
    assert_eq!(
        document["data"]["recovery-key"],
        serde_json::Value::String("Y21WamIzWmxjbms9".into())
    );
    assert_eq!(
        document["data"]["root-token"],
        serde_json::Value::String("cy5yb290dG9rZW4=".into())
    );
}

#[tokio::test]
async fn a_kept_init_secret_is_not_written_again_and_other_modes_do_nothing() {
    let (client, requests) = mock_store_client("{}");
    let mut spec = platform_store();
    spec.dry_run = true;
    let status = ensure_openbao_init(&context(client), &spec)
        .await
        .expect("platform mode runs the step");
    assert!(!status.ready);
    assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
    assert!(
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .all(|(method, _, _)| method != "POST"),
        "a dry run must not initialise the store"
    );
    let (client, requests) = mock_client(true);
    assert!(
        ensure_openbao_init(&context(client), &platform("platform", false))
            .await
            .is_none(),
        "secrets.mode none must not touch the store"
    );
    assert!(
        requests.lock().expect("requests poisoned").is_empty(),
        "secrets.mode none must not touch the cluster"
    );
}

#[tokio::test]
async fn group_stores_only_for_platform_mode() {
    for mode in ["none", "external"] {
        let mut spec = platform(mode, false);
        spec.secrets.mode = if mode == "none" {
            SecretsMode::None
        } else {
            SecretsMode::External
        };
        spec.secrets.groups = vec!["analytics".into()];
        let (client, requests) = mock_client_with_init("probe-token", true);
        assert!(ensure_group_stores(&context(client), &spec).await.is_none());
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }
}

#[test]
fn a_group_store_can_read_only_its_own_path() {
    let policy = crate::secrets::group_policy("analytics");
    assert!(policy.contains("secret/data/connections/group/analytics/*"));
    assert!(!policy.contains("finance"));
    let store = crate::secrets::group_secret_store("stardelt", "analytics");
    assert_eq!(store["metadata"]["name"], "openbao-analytics");
    assert_eq!(
        store["spec"]["provider"]["vault"]["auth"]["kubernetes"]["role"],
        "eso-stardelt-analytics"
    );
    assert_eq!(
        store["spec"]["provider"]["vault"]["auth"]["kubernetes"]["serviceAccountRef"]["name"],
        "eso-analytics"
    );
    assert_eq!(
        store["spec"]["provider"]["vault"]["server"],
        "http://openbao.stardelt.svc.cluster.local:8200"
    );
    assert_eq!(store["spec"]["provider"]["vault"]["path"], "secret");
    assert_eq!(store["spec"]["provider"]["vault"]["version"], "v2");
}

#[tokio::test]
async fn group_stores_write_the_policy_and_the_role() {
    let (client, requests) = mock_client_with_init("probe-token", true);
    let mut spec = platform("platform", false);
    spec.secrets.mode = SecretsMode::Platform;
    spec.secrets.groups = vec!["analytics".into(), "finance".into()];
    let status = ensure_group_stores(&context(client), &spec)
        .await
        .expect("a status");
    assert!(status.ready);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .contains("2 group store(s)")
    );
    let reqs = requests.lock().expect("requests poisoned").clone();
    let mut index = 0usize;
    let expect =
        |reqs: &Vec<(String, String, String)>, index: &mut usize, method: &str, path: &str| {
            let pos = reqs[*index..]
                .iter()
                .position(|(m, p, _)| m == method && p.contains(path))
                .unwrap_or_else(|| {
                    panic!("missing {method} containing {path} after {index}: {reqs:?}")
                });
            *index += pos + 1;
        };
    expect(&reqs, &mut index, "POST", "/proxy/v1/sys/auth/kubernetes");
    expect(
        &reqs,
        &mut index,
        "POST",
        "/proxy/v1/auth/kubernetes/config",
    );
    expect(
        &reqs,
        &mut index,
        "PUT",
        "/proxy/v1/sys/policies/acl/eso-stardelt-analytics",
    );
    expect(
        &reqs,
        &mut index,
        "POST",
        "/proxy/v1/auth/kubernetes/role/eso-stardelt-analytics",
    );
    expect(&reqs, &mut index, "PATCH", "/serviceaccounts/eso-analytics");
    expect(
        &reqs,
        &mut index,
        "PATCH",
        "/secretstores/openbao-analytics",
    );
    expect(
        &reqs,
        &mut index,
        "PUT",
        "/proxy/v1/sys/policies/acl/eso-stardelt-finance",
    );
    expect(
        &reqs,
        &mut index,
        "POST",
        "/proxy/v1/auth/kubernetes/role/eso-stardelt-finance",
    );
    expect(&reqs, &mut index, "PATCH", "/serviceaccounts/eso-finance");
    expect(&reqs, &mut index, "PATCH", "/secretstores/openbao-finance");
    for (method, path, body) in &reqs {
        assert!(!path.contains("probe-token"), "{method} {path}");
        assert!(!body.contains("probe-token"), "{method} {path} body");
    }
}

#[tokio::test]
async fn group_stores_report_a_missing_init_secret() {
    let (client, requests) = mock_client_with_init("probe-token", false);
    let mut spec = platform("platform", false);
    spec.secrets.mode = SecretsMode::Platform;
    spec.secrets.groups = vec!["analytics".into()];
    let status = ensure_group_stores(&context(client), &spec)
        .await
        .expect("a status");
    assert!(!status.ready);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .contains("openbao-init")
    );
    let reqs = requests.lock().expect("requests poisoned");
    assert!(
        reqs.iter()
            .all(|(method, _, _)| method != "PUT" && method != "POST"),
        "no store writes expected: {reqs:?}"
    );
}

/// stardelt/stardelt#1706: a namespace Helm created with `--create-namespace` carries no
/// `pod-security.kubernetes.io/*` label, so the operator adds the floor.
#[test]
fn needs_floor_is_true_when_the_namespace_carries_no_pod_security_label() {
    let labels = BTreeMap::from([(
        "kubernetes.io/metadata.name".to_string(),
        "stardelt".to_string(),
    )]);
    assert!(needs_floor(&labels));
    assert!(needs_floor(&BTreeMap::new()));
}

/// An administrator's own level is not overridden.
#[test]
fn needs_floor_is_false_when_an_administrator_set_the_enforce_level() {
    let labels = BTreeMap::from([(
        "pod-security.kubernetes.io/enforce".to_string(),
        "baseline".to_string(),
    )]);
    assert!(!needs_floor(&labels));
}

/// stardelt/stardelt#1706: the patch carries `metadata.labels` and nothing else.
#[tokio::test]
async fn an_existing_namespace_without_the_floor_is_patched_with_labels_only() {
    let (client, requests) = mock_namespace(serde_json::json!({
        "kubernetes.io/metadata.name": "stardelt"
    }));
    let status = ensure_namespace(&context(client), "stardelt", false).await;
    assert!(status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("present; the Pod Security floor added")
    );
    let reqs = requests.lock().expect("requests poisoned");
    let patches: Vec<_> = reqs
        .iter()
        .filter(|(method, _, _)| method == "PATCH")
        .collect();
    assert_eq!(patches.len(), 1, "{reqs:?}");
    let body: serde_json::Value = serde_json::from_str(&patches[0].2).expect("patch body");
    let object = body.as_object().expect("an object");
    assert_eq!(object.keys().cloned().collect::<Vec<_>>(), vec!["metadata"]);
    let metadata = object["metadata"].as_object().expect("metadata");
    assert_eq!(metadata.keys().cloned().collect::<Vec<_>>(), vec!["labels"]);
    let labels = metadata["labels"].as_object().expect("labels");
    assert_eq!(labels.len(), 7, "{labels:?}");
    assert_eq!(labels["pod-security.kubernetes.io/enforce"], "restricted");
    assert_eq!(labels["pod-security.kubernetes.io/warn"], "restricted");
    assert_eq!(labels["pod-security.kubernetes.io/audit"], "restricted");
}

/// An administrator's level is a decision: the operator sends no patch at all.
#[tokio::test]
async fn an_existing_namespace_with_its_own_level_is_left_alone() {
    let (client, requests) = mock_namespace(serde_json::json!({
        "pod-security.kubernetes.io/enforce": "baseline"
    }));
    let status = ensure_namespace(&context(client), "stardelt", false).await;
    assert!(status.ready);
    assert_eq!(
        status.message.as_deref(),
        Some("present (labels left as they are)")
    );
    let reqs = requests.lock().expect("requests poisoned");
    assert!(
        reqs.iter().all(|(method, _, _)| method != "PATCH"),
        "{reqs:?}"
    );
}

/// A dry run reports the plan and writes nothing.
#[tokio::test]
async fn a_dry_run_names_the_floor_but_sends_no_patch() {
    let (client, requests) = mock_namespace(serde_json::json!({}));
    let status = ensure_namespace(&context(client), "stardelt", true).await;
    assert!(!status.ready);
    assert!(
        status
            .message
            .as_deref()
            .unwrap_or("")
            .contains("planned (dry-run)"),
        "{:?}",
        status.message
    );
    let reqs = requests.lock().expect("requests poisoned");
    assert!(
        reqs.iter().all(|(method, _, _)| method != "PATCH"),
        "{reqs:?}"
    );
}

/// The floor the platform installs is complete: all six labels cause no further patch.
#[test]
fn needs_floor_is_false_when_all_six_labels_are_present() {
    let labels = platform_namespace("stardelt")
        .metadata
        .labels
        .expect("the floor has labels");
    let six = labels
        .iter()
        .filter(|(key, _)| key.starts_with("pod-security.kubernetes.io/"))
        .count();
    assert_eq!(six, 6);
    assert!(!needs_floor(&labels));
}
