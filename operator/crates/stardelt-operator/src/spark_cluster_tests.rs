use super::*;
use crate::crd::{
    ConnectionKeyRef, SparkClusterOwner, SparkClusterState, SparkEnvVar, SparkResources,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Client;
use std::sync::Mutex;

fn runtime() -> RuntimeEntry {
    RuntimeEntry {
        image: "ghcr.io/example/spark@sha256:runtime".into(),
        spark_version: "4.0.1".into(),
        service_account: "spark-runtime".into(),
        spark_conf: BTreeMap::from([
            ("spark.sql.shuffle.partitions".to_string(), "8".to_string()),
            (
                "spark.kubernetes.namespace".to_string(),
                "wrong".to_string(),
            ),
        ]),
    }
}

fn spec() -> SparkClusterSpec {
    SparkClusterSpec {
        display_name: None,
        owner: SparkClusterOwner {
            group: Some("mobility-analytics".into()),
            user: None,
        },
        viewers: vec![],
        size: SparkClusterSize::Small,
        driver: None,
        executor: None,
        max_executors: None,
        runtime: "spark-4.0-py3.12".into(),
        image: None,
        env: vec![],
        spark_conf: BTreeMap::new(),
        idle_stop_minutes: 60,
        state: SparkClusterState::Stopped,
    }
}

/// A live cluster carries the driver-identity finalizer, the steady state a reconcile leaves
/// (#1147); a test that wants the first reconcile builds `fresh_cluster`.
fn cluster(state: SparkClusterState) -> SparkCluster {
    SparkCluster {
        metadata: ObjectMeta {
            name: Some("trial".into()),
            namespace: Some("data".into()),
            uid: Some("uid-1".into()),
            generation: Some(1),
            finalizers: Some(vec![DRIVER_IDENTITY_FINALIZER.into()]),
            ..Default::default()
        },
        spec: SparkClusterSpec { state, ..spec() },
        status: None,
    }
}

fn catalogue() -> ConfigMap {
    ConfigMap {
            metadata: ObjectMeta {
                name: Some(RUNTIME_CATALOGUE.into()),
                namespace: Some("data".into()),
                ..Default::default()
            },
            data: Some(BTreeMap::from([(
                "spark-4.0-py3.12".to_string(),
                r#"{"image":"ghcr.io/example/spark@sha256:runtime","sparkVersion":"4.0.1","serviceAccount":"spark-runtime","sparkConf":{"spark.sql.shuffle.partitions":"8"}}"#.to_string(),
            )])),
            ..Default::default()
        }
}

fn mock_client<F>(handler: F) -> (Client, Arc<Mutex<Vec<String>>>)
where
    F: Fn(&str, &str, &str) -> (u16, String) + Send + Sync + 'static,
{
    use http_body_util::BodyExt;
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorder = requests.clone();
    let handler = Arc::new(handler);
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let handler = handler.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        async move {
            let body_bytes = request
                .into_body()
                .collect()
                .await
                .map(|b| b.to_bytes().to_vec())
                .unwrap_or_default();
            let body = String::from_utf8_lossy(&body_bytes).to_string();
            recorder
                .lock()
                .expect("requests poisoned")
                .push(format!("{method} {path}?{query} {body}"));
            let (status, document) = match identity_response(&method, &path) {
                Some(response) => response,
                None => handler(&method, &path, &body),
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
    (Client::new(service, "stardelt"), requests)
}

fn ctx(client: Client) -> Arc<Context> {
    Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ))
}

/// A context whose platform store holds the `PlatformInstance` for `data`
/// (#1826 slice 1 reads it for the cluster's public front).
fn ctx_with_platform(client: Client, spec: serde_json::Value) -> Arc<Context> {
    let (platforms, mut writer) = kube::runtime::reflector::store();
    let (identity, _identity_writer) = kube::runtime::reflector::store();
    writer.apply_watcher_event(&kube::runtime::watcher::Event::Init);
    writer.apply_watcher_event(&kube::runtime::watcher::Event::InitApply(
        serde_json::from_value(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": spec,
        }))
        .expect("deserialize PlatformInstance"),
    ));
    writer.apply_watcher_event(&kube::runtime::watcher::Event::InitDone);
    drop(writer);
    Arc::new(Context {
        client,
        helm: Arc::new(crate::helm::testing::RecordingRunner::default()),
        keycloak: Arc::new(crate::principal_keycloak::HttpKeycloakTransport),
        platforms,
        identity,
    })
}

fn platform_spec() -> serde_json::Value {
    json!({
        "namespace": "data",
        "baseDomain": "data.example.com",
        "identity": { "mode": "platform" },
        "ingress": { "enabled": true },
    })
}

/// The mock of a reconcile that applies the cluster's public front: every typed apply
/// answers with the kind it was sent.
fn front_mock() -> (Client, Arc<Mutex<Vec<String>>>) {
    mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                200,
                serde_json::to_string(&catalogue()).expect("catalogue JSON"),
            );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        let object = if method == "PATCH" && path.contains("/networkpolicies/") {
            let name = path.rsplit('/').next().unwrap_or("spc-trial-ingress");
            json!({"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy",
                       "metadata":{"name":name,"namespace":"data"}})
        } else if method == "PATCH" && path.contains("/configmaps/spc-trial-auth") {
            json!({"apiVersion":"v1","kind":"ConfigMap",
                       "metadata":{"name":"spc-trial-auth","namespace":"data"}})
        } else if method == "PATCH" && path.contains("/deployments/spc-trial-auth") {
            json!({"apiVersion":"apps/v1","kind":"Deployment",
                       "metadata":{"name":"spc-trial-auth","namespace":"data"}})
        } else if method == "PATCH" && path.contains("/services/spc-trial-auth") {
            json!({"apiVersion":"v1","kind":"Service",
                       "metadata":{"name":"spc-trial-auth","namespace":"data"}})
        } else if method == "PATCH" && path.contains("/ingresses/spark-trial") {
            json!({"apiVersion":"networking.k8s.io/v1","kind":"Ingress",
                       "metadata":{"name":"spark-trial","namespace":"data"}})
        } else if method == "PATCH" && path.contains("/grpcroutes/") {
            json!({"apiVersion":"gateway.networking.k8s.io/v1","kind":"GRPCRoute",
                       "metadata":{"name":"spark-trial","namespace":"data"}})
        } else if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            json!({"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster",
                       "metadata":{"name":"trial","namespace":"data"},
                       "spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},
                       "status":{"phase":"Starting"}})
        } else {
            json!({"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect",
                       "metadata":{"name":"spc-trial","namespace":"data"}})
        };
        (200, object.to_string())
    })
}

/// The ServiceAccount the request applies, echoed back with a uid: a typed server-side apply
/// refuses a response of another object, and the status records the object it was given
/// (#1102).
fn sa_name_in(path: &str) -> Option<String> {
    let name = path
        .split('/')
        .skip_while(|segment| *segment != "serviceaccounts")
        .nth(1)?;
    (name.starts_with("spark-cluster-driver") || name == "spark-executor").then(|| name.to_string())
}

/// The driver identities and the two cluster guards always answer with a document of their own
/// kind: a typed server-side apply refuses a response of another kind (operator#773,
/// operator#775).
fn identity_response(method: &str, path: &str) -> Option<(u16, String)> {
    // Slice 5: the compute Namespace apply echoes a Namespace, so no per-test mock needs
    // a change (a typed server-side apply refuses a response of another kind).
    if method == "PATCH"
        && path.starts_with("/api/v1/namespaces/")
        && !path.contains("/services/")
        && !path.contains("/serviceaccounts/")
        && !path.contains("/configmaps/")
        && !path.contains("/pods/")
        && !path.contains("/events/")
    {
        let name = path.rsplit('/').next().unwrap_or("data-compute");
        return Some((
            200,
            json!({"apiVersion":"v1","kind":"Namespace","metadata":{"name":name}}).to_string(),
        ));
    }
    if path.contains("/services/spc-") && path.contains("-server") {
        // Slice 5 trap (#3083 decision 6): the alias Service read answers 404 (nothing
        // applied yet) and its apply echoes a Service. The front's `spc-trial-auth`
        // Service is a different name and is unaffected.
        if method == "GET" {
            return Some((
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"services not found","reason":"NotFound","code":404}"#.into(),
                ));
        }
        if method == "PATCH" {
            let name = path.rsplit('/').next().unwrap_or("spc-trial-server");
            return Some((
                    200,
                    json!({"apiVersion":"v1","kind":"Service","metadata":{"name":name,"namespace":"data"}})
                        .to_string(),
                ));
        }
    }
    // A cluster owned by a group applies `spark-cluster-driver-<group>` (#493), so the mock
    // answers with the name the request asked for, and a uid the status can record (#1102).
    // The deletion branch also deletes the `SparkConnect`'s ingress policy in the compute
    // namespace (#3083): a typed delete refuses a response of another kind, so the mock
    // echoes the policy the request names. The `SparkConnect` delete needs no echo — the
    // `DynamicObject` fallback already answers one.
    if method == "DELETE" && path.contains("/networkpolicies/spc-") {
        let name = path.rsplit('/').next().unwrap_or("spc-trial-ingress");
        return Some((
                200,
                json!({"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":name,"namespace":"data-compute"}})
                    .to_string(),
            ));
    }
    let object_name = path.rsplit('/').next().unwrap_or("spark-cluster-driver");
    let object = if let Some(name) = sa_name_in(path) {
        json!({
            "apiVersion": "v1",
            "kind": "ServiceAccount",
            "metadata": { "name": name, "namespace": "data", "uid": "uid-sa" }
        })
    } else if path.contains("/roles/spark-cluster-driver") {
        json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": { "name": object_name, "namespace": "data" }
        })
    } else if path.contains("/rolebindings/spark-cluster-driver") {
        json!({
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": { "name": object_name, "namespace": "data" }
        })
    } else if path.contains("/validatingadmissionpolicies/spark-cluster-executor-pods") {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": { "name": "spark-cluster-executor-pods" }
        })
    } else if path.contains("/validatingadmissionpolicybindings/spark-cluster-executor-pods") {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": { "name": "spark-cluster-executor-pods-data" }
        })
    } else if path.contains("/validatingadmissionpolicies/spark-cluster-configmaps") {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicy",
            "metadata": { "name": "spark-cluster-configmaps" }
        })
    } else if path.contains("/validatingadmissionpolicybindings/spark-cluster-configmaps") {
        json!({
            "apiVersion": "admissionregistration.k8s.io/v1",
            "kind": "ValidatingAdmissionPolicyBinding",
            "metadata": { "name": "spark-cluster-configmaps-data" }
        })
    } else {
        return None;
    };
    Some((200, object.to_string()))
}

#[test]
fn presets_give_the_documented_numbers() {
    assert_eq!(preset(SparkClusterSize::Small), (1, "2Gi", 1, "2Gi", 2));
    assert_eq!(preset(SparkClusterSize::Medium), (2, "4Gi", 2, "4Gi", 4));
    assert_eq!(preset(SparkClusterSize::Large), (4, "8Gi", 4, "8Gi", 8));
}

fn pod(status: Value) -> Pod {
    serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "p", "namespace": "data"},
        "status": status,
    }))
    .expect("pod fixture")
}

fn ready_pod() -> Pod {
    pod(json!({"conditions": [{"type": "Ready", "status": "True"}]}))
}

fn crashloop_pod() -> Pod {
    pod(json!({
        "conditions": [],
        "containerStatuses": [{
            "name": "spark-kubernetes-driver",
            "state": {"waiting": {"reason": "CrashLoopBackOff"}},
        }],
    }))
}

fn terminated_pod(code: i32, finished_at: &str) -> Pod {
    pod(json!({
        "conditions": [],
        "containerStatuses": [{
            "name": "spark-kubernetes-driver",
            "state": {"terminated": {"exitCode": code, "reason": "Error", "finishedAt": finished_at}},
        }],
    }))
}

#[test]
fn dead_driver_reports_a_killed_server_after_the_grace() {
    let now: k8s_openapi::jiff::Timestamp = "2026-11-27T06:20:00Z".parse().unwrap();
    assert_eq!(
        dead_driver(&terminated_pod(137, "2026-11-27T06:08:20Z"), now),
        Some(137)
    );
    assert_eq!(
        dead_driver(&terminated_pod(1, "2026-11-27T06:18:00Z"), now),
        None
    );
}

#[test]
fn a_running_or_waiting_pod_is_not_dead() {
    let now: k8s_openapi::jiff::Timestamp = "2026-11-27T06:20:00Z".parse().unwrap();
    assert_eq!(dead_driver(&ready_pod(), now), None);
    assert_eq!(dead_driver(&crashloop_pod(), now), None);
}

#[test]
fn a_recreate_deletes_the_clusters_connect_and_names_the_pod() {
    let (connect, sentence) = recreate_of("demo", "spc-demo-server", 137);
    assert_eq!(connect, "spc-demo");
    assert_eq!(
        sentence,
        "the server pod spc-demo-server exited with 137; recreating the server"
    );
}

#[test]
fn phase_and_message_reads_the_server_pod() {
    assert_eq!(
        phase_and_message(Some("running"), Some("p"), Some(&ready_pod())),
        ("Running", None)
    );
    assert_eq!(
        phase_and_message(Some("running"), Some("p"), Some(&crashloop_pod())),
        (
            "Starting",
            Some("the server pod p is not ready (CrashLoopBackOff)".to_string())
        )
    );
    assert_eq!(
        phase_and_message(Some("failed"), Some("p"), Some(&ready_pod())),
        ("Failed", None)
    );
}

#[test]
fn the_spec_overrides_the_preset_field_by_field() {
    let mut s = spec();
    s.size = SparkClusterSize::Medium;
    s.driver = Some(SparkResources {
        cores: Some(3),
        memory: None,
    });
    s.executor = Some(SparkResources {
        cores: None,
        memory: Some("6Gi".into()),
    });
    s.max_executors = Some(6);
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(object.data.pointer("/spec/server/cores"), Some(&json!(3)));
    assert_eq!(
        object.data.pointer("/spec/server/memory"),
        Some(&json!("4g"))
    );
    assert_eq!(object.data.pointer("/spec/executor/cores"), Some(&json!(2)));
    assert_eq!(
        object.data.pointer("/spec/executor/memory"),
        Some(&json!("6g"))
    );
    assert_eq!(
        object.data.pointer("/spec/dynamicAllocation/maxExecutors"),
        Some(&json!(6))
    );
}

#[test]
fn a_built_connect_carries_the_spark_operators_memory_unit() {
    let object =
        spark_connect("trial", "data", "data-compute", &spec(), &runtime()).expect("build");
    assert_eq!(
        object.data.pointer("/spec/server/memory"),
        Some(&json!("2g"))
    );
    assert_eq!(
        object.data.pointer("/spec/executor/memory"),
        Some(&json!("2g"))
    );

    let mut s = spec();
    s.driver = Some(SparkResources {
        cores: None,
        memory: Some("512Mi".into()),
    });
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(
        object.data.pointer("/spec/server/memory"),
        Some(&json!("512m"))
    );
}

#[test]
fn a_pinned_spec_image_beats_the_runtime_image() {
    let mut s = spec();
    s.image = Some("ghcr.io/example/custom@sha256:abc".into());
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(
        object.data.pointer("/spec/image"),
        Some(&json!("ghcr.io/example/custom@sha256:abc"))
    );

    let object =
        spark_connect("trial", "data", "data-compute", &spec(), &runtime()).expect("build");
    assert_eq!(
        object.data.pointer("/spec/image"),
        Some(&json!("ghcr.io/example/spark@sha256:runtime"))
    );
}

#[test]
fn the_platform_owned_keys_win_over_the_spec() {
    let mut s = spec();
    s.spark_conf.insert(
        "spark.kubernetes.namespace".to_string(),
        "elsewhere".to_string(),
    );
    s.spark_conf
        .insert("spark.sql.shuffle.partitions".to_string(), "16".to_string());
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(
        object
            .data
            .pointer("/spec/sparkConf/spark.kubernetes.namespace"),
        Some(&json!("data-compute"))
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/sparkConf/spark.kubernetes.authenticate.driver.serviceAccountName"),
        None
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/server/template/spec/serviceAccountName"),
        Some(&json!("spark-cluster-driver-mobility-analytics"))
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/sparkConf/spark.sql.shuffle.partitions"),
        Some(&json!("16"))
    );
}

#[test]
fn a_person_owned_cluster_keeps_the_shared_driver() {
    let s = SparkClusterSpec {
        owner: SparkClusterOwner {
            group: None,
            user: Some("ada".into()),
        },
        ..spec()
    };
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(
        object
            .data
            .pointer("/spec/server/template/spec/serviceAccountName"),
        Some(&json!("spark-cluster-driver"))
    );
}

#[test]
fn the_driver_and_the_executors_have_different_identities() {
    let object =
        spark_connect("trial", "data", "data-compute", &spec(), &runtime()).expect("build");
    assert_eq!(
        object
            .data
            .pointer("/spec/server/template/spec/serviceAccountName"),
        Some(&json!("spark-cluster-driver-mobility-analytics"))
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/executor/template/spec/serviceAccountName"),
        Some(&json!("spark-runtime"))
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/sparkConf/spark.kubernetes.authenticate.executor.serviceAccountName"),
        None
    );
}

#[test]
fn the_driver_and_executor_templates_are_pod_security_restricted() {
    let object =
        spark_connect("trial", "data", "data-compute", &spec(), &runtime()).expect("build");
    for template in ["/spec/server/template/spec", "/spec/executor/template/spec"] {
        assert_eq!(
            object
                .data
                .pointer(&format!("{template}/securityContext/runAsNonRoot")),
            Some(&json!(true)),
            "{template} pod securityContext"
        );
        assert_eq!(
            object
                .data
                .pointer(&format!("{template}/securityContext/runAsUser")),
            Some(&json!(185)),
            "{template} runAsUser"
        );
        assert_eq!(
            object
                .data
                .pointer(&format!("{template}/securityContext/seccompProfile/type")),
            Some(&json!("RuntimeDefault")),
            "{template} seccompProfile"
        );
        let container = format!("{template}/containers/0/securityContext");
        assert_eq!(
            object
                .data
                .pointer(&format!("{container}/allowPrivilegeEscalation")),
            Some(&json!(false)),
            "{container} allowPrivilegeEscalation"
        );
        assert_eq!(
            object
                .data
                .pointer(&format!("{container}/capabilities/drop")),
            Some(&json!(["ALL"])),
            "{container} capabilities"
        );
    }
}

#[test]
fn labels_name_the_cluster_and_its_platform_without_an_owner_reference() {
    let object =
        spark_connect("trial", "data", "data-compute", &spec(), &runtime()).expect("build");
    assert_eq!(object.metadata.name.as_deref(), Some("spc-trial"));
    assert_eq!(object.metadata.namespace.as_deref(), Some("data-compute"));
    let labels = object.metadata.labels.expect("labels");
    assert_eq!(labels["app.kubernetes.io/managed-by"], "stardelt-operator");
    assert_eq!(labels["stardelt.io/spark-cluster"], "trial");
    assert_eq!(labels["stardelt.io/spark-cluster-namespace"], "data");
    // A cross-namespace owner reference is rejected, so the compute copy carries none
    // (stardelt/stardelt#3083 slice 5): the controller maps back through the labels.
    assert!(
        object
            .metadata
            .owner_references
            .unwrap_or_default()
            .is_empty(),
        "the compute SparkConnect carries no owner reference"
    );
}

#[test]
fn cluster_of_connect_maps_a_compute_connect_to_its_platform_cluster() {
    let connect: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "sparkoperator.k8s.io/v1alpha1",
        "kind": "SparkConnect",
        "metadata": {
            "name": "spc-trial",
            "namespace": "data-compute",
            "labels": {
                "stardelt.io/spark-cluster": "trial",
                "stardelt.io/spark-cluster-namespace": "data",
            },
        },
    }))
    .expect("connect fixture");
    let reference = cluster_of_connect(&connect).expect("maps back");
    assert_eq!(reference.name, "trial");
    assert_eq!(reference.namespace.as_deref(), Some("data"));
}

#[test]
fn cluster_of_connect_needs_the_cluster_label() {
    let connect: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "sparkoperator.k8s.io/v1alpha1",
        "kind": "SparkConnect",
        "metadata": { "name": "spc-trial", "namespace": "data-compute" },
    }))
    .expect("connect fixture");
    assert!(cluster_of_connect(&connect).is_none());
}

#[test]
fn env_with_a_connection_ref_is_not_supported_yet() {
    let mut s = spec();
    s.env = vec![SparkEnvVar {
        name: "TOKEN".into(),
        value: None,
        connection_ref: Some(ConnectionKeyRef {
            name: "store".into(),
            key: "token".into(),
        }),
    }];
    assert_eq!(
        spark_connect("trial", "data", "data-compute", &s, &runtime()).unwrap_err(),
        "connectionRef is not supported yet (internal#161 slice 7)"
    );
}

#[test]
fn a_literal_env_is_passed_to_driver_and_executors() {
    let mut s = spec();
    s.env = vec![SparkEnvVar {
        name: "MODE".into(),
        value: Some("dev".into()),
        connection_ref: None,
    }];
    let object = spark_connect("trial", "data", "data-compute", &s, &runtime()).expect("build");
    assert_eq!(
        object
            .data
            .pointer("/spec/server/template/spec/containers/0/env"),
        Some(&json!([{ "name": "MODE", "value": "dev" }]))
    );
    assert_eq!(
        object
            .data
            .pointer("/spec/executor/template/spec/containers/0/env"),
        Some(&json!([{ "name": "MODE", "value": "dev" }]))
    );
}

/// #493 design question 1: the driver can read its own catalog token, the executors cannot.
#[test]
fn the_driver_reads_a_projected_catalog_token_and_an_executor_does_not() {
    let connect = spark_connect(
        "analytics",
        "stardelt",
        "stardelt-compute",
        &spec(),
        &runtime(),
    )
    .expect("renders");
    let server = &connect.data["spec"]["server"]["template"]["spec"];
    let volume = &server["volumes"][0];
    assert_eq!(volume["name"], json!("catalog-token"));
    // The literal, not the constant: a constant that drifts from the catalog's verified audience
    // is the defect this pins (#538, `make verify-catalog-workload-auth`).
    assert_eq!(
        volume["projected"]["sources"][0]["serviceAccountToken"]["audience"],
        json!("stardelt-catalog-workload")
    );
    assert_eq!(
        volume["projected"]["sources"][0]["serviceAccountToken"]["path"],
        json!("token")
    );
    assert_eq!(
        server["containers"][0]["volumeMounts"][0]["mountPath"],
        json!(CATALOG_TOKEN_MOUNT)
    );
    assert_eq!(
        server["containers"][0]["volumeMounts"][0]["readOnly"],
        json!(true)
    );

    let executor = &connect.data["spec"]["executor"]["template"]["spec"];
    assert!(
        executor.get("volumes").is_none(),
        "an executor holds no catalog token: it uses the vended storage credential"
    );
}

#[test]
fn an_unknown_runtime_names_the_known_ones() {
    let err = runtime_entry(&catalogue(), "spark-4.1-py3.13").unwrap_err();
    assert_eq!(
        err,
        "unknown runtime spark-4.1-py3.13; known: spark-4.0-py3.12"
    );
}

#[test]
fn a_missing_catalogue_is_reported() {
    let mut cm = catalogue();
    cm.data = None;
    assert_eq!(
        runtime_entry(&cm, "spark-4.0-py3.12").unwrap_err(),
        "the runtime catalogue stardelt-spark-runtimes is missing"
    );
}

#[tokio::test]
async fn the_driver_identity_is_applied_before_the_connect() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    let lines: Vec<&str> = log.lines().collect();
    let connect = lines
        .iter()
        .position(|line| line.starts_with("PATCH") && line.contains("/sparkconnects/spc-trial"))
        .expect("the SparkConnect is written");
    for path in [
        "serviceaccounts/spark-executor",
        "serviceaccounts/spark-cluster-driver",
        "serviceaccounts/spark-cluster-driver-mobility-analytics",
        "roles/spark-cluster-driver",
        "rolebindings/spark-cluster-driver",
        "rolebindings/spark-cluster-driver-mobility-analytics",
        "validatingadmissionpolicies/spark-cluster-executor-pods",
        "validatingadmissionpolicybindings/spark-cluster-executor-pods-data",
        "validatingadmissionpolicies/spark-cluster-configmaps",
        "validatingadmissionpolicybindings/spark-cluster-configmaps-data",
    ] {
        let index = lines
            .iter()
            .position(|line| line.starts_with("PATCH") && line.contains(path))
            .unwrap_or_else(|| panic!("{path} is applied: {log}"));
        assert!(
            index < connect,
            "{path} must be applied before the SparkConnect: {log}"
        );
    }
    let status = lines
        .iter()
        .rfind(|line| line.starts_with("PATCH") && line.contains("/sparkclusters/trial/status"))
        .expect("a status write");
    let body = status
        .split_once(' ')
        .and_then(|(_, rest)| rest.split_once(' '))
        .map(|(_, body)| body)
        .expect("the recorded line carries the body");
    let body: Value = serde_json::from_str(body).expect("the status patch is JSON");
    assert_eq!(
        body["status"]["workloadIdentity"],
        json!("kubernetes~uid-sa"),
        "{log}"
    );
    // The fixture's cluster is owned by `mobility-analytics`, so the driver runs as the
    // group's ServiceAccount (#493, #1100): the status names that one, not the shared one.
    assert_eq!(
        body["status"]["driverServiceAccount"],
        json!("spark-cluster-driver-mobility-analytics"),
        "{log}"
    );
}

#[tokio::test]
async fn the_executor_identity_mounts_no_token_and_is_applied_once_per_reconcile() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    let _ = action;
    let log = requests.lock().expect("requests").join("\n");
    let lines: Vec<&str> = log.lines().collect();
    let count = lines
        .iter()
        .filter(|line| line.starts_with("PATCH") && line.contains("serviceaccounts/spark-executor"))
        .count();
    assert_eq!(count, 1, "spark-executor applied exactly once: {log}");
    assert_eq!(
        crate::spark::executor_service_account("data").automount_service_account_token,
        Some(false)
    );
}

/// The fixture cluster with the owner group and the driver identity a previous reconcile
/// left in `status` (#1102).
fn cluster_with_status(
    state: SparkClusterState,
    group: Option<&str>,
    driver: &str,
) -> SparkCluster {
    let mut object = cluster(state);
    object.spec.owner.group = group.map(str::to_string);
    object.status = Some(crate::crd::SparkClusterStatus {
        driver_service_account: Some(driver.into()),
        ..Default::default()
    });
    object
}

fn listed_cluster(name: &str, group: &str) -> Value {
    json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "SparkCluster",
        "metadata": { "name": name, "namespace": "data" },
        "spec": {
            "owner": { "group": group },
            "runtime": "spark-4.0-py3.12",
            "state": "Running"
        }
    })
}

fn cluster_list(items: Vec<Value>) -> String {
    json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "SparkClusterList",
        "items": items,
    })
    .to_string()
}

/// The answers a reconcile needs once it is past the driver identity: the namespace's
/// clusters (the prune guard's LIST), the runtime catalogue, the SparkConnect, the ingress
/// policy and the status write. The DELETE answers come from `identity_response`, which
/// echoes the ServiceAccount and the RoleBinding the request names.
fn prune_mock(list: String) -> (Client, Arc<Mutex<Vec<String>>>) {
    mock_client(move |method, path, _body| {
        if method == "GET" && path.ends_with("/sparkclusters") {
            return (200, list.clone());
        }
        if method == "PATCH" && path.ends_with("/sparkclusters/trial") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"new"},"runtime":"spark-4.0-py3.12","state":"Running"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"new"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    })
}

/// The LIST of the prune guard, as recorded in the request log.
fn lists_clusters(log: &str) -> bool {
    log.lines()
        .any(|line| line.starts_with("GET") && line.contains("/sparkclusters"))
}

/// The finalizer patch of the cluster object itself, as recorded in the request log (the
/// status write patches `/sparkclusters/trial/status` and is not this one).
fn finalizer_patch(log: &str) -> Option<String> {
    log.lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/sparkclusters/trial?"))
        .map(str::to_string)
}

/// The status patches the mock recorded, each body parsed. A request line is
/// `METHOD path?query body`.
fn status_patches(requests: &Arc<Mutex<Vec<String>>>) -> Vec<Value> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|line| line.starts_with("PATCH ") && line.contains("/sparkclusters/trial/status?"))
        .filter_map(|line| line.splitn(3, ' ').nth(2).map(str::to_string))
        .map(|body| serde_json::from_str(&body).expect("a patch body is JSON"))
        .collect()
}

#[tokio::test]
async fn a_changed_owner_group_prunes_the_previous_driver_identity() {
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "new")]));
    let cluster = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-old",
    );
    reconcile_spark_cluster(Arc::new(cluster), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    for path in [
        "/serviceaccounts/spark-cluster-driver-old",
        "/rolebindings/spark-cluster-driver-old",
    ] {
        assert!(
            log.lines()
                .any(|line| line.starts_with("DELETE") && line.contains(path)),
            "{path} is pruned: {log}"
        );
    }
}

#[tokio::test]
async fn a_no_op_reconcile_sends_no_status_patch() {
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "new")]));
    let cluster = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-new",
    );
    reconcile_spark_cluster(Arc::new(cluster), ctx(client.clone()))
        .await
        .expect("reconcile");
    let first = status_patches(&requests);
    assert_eq!(first.len(), 1, "the first reconcile writes the status");
    let status: crate::crd::SparkClusterStatus = serde_json::from_value(first[0]["status"].clone())
        .expect("the patch body carries a SparkClusterStatus");

    // The controller reads the status back on the next event: nothing changed, so nothing is
    // written (#274 rule 1). Without the guard the 300 s requeue patches forever (#1340).
    let mut current = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-new",
    );
    current.status = Some(status);
    requests.lock().expect("requests poisoned").clear();
    let action = reconcile_spark_cluster(Arc::new(current), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let patches = status_patches(&requests);
    assert!(
        patches.is_empty(),
        "no status patch for an unchanged status: {patches:?}"
    );
}

#[tokio::test]
async fn a_changed_spark_cluster_status_is_patched() {
    // A stored status whose phase is stale: the next phase must be written.
    let mut cluster = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-new",
    );
    cluster.status.as_mut().expect("status").phase = "Running".into();
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "new")]));
    reconcile_spark_cluster(Arc::new(cluster), ctx(client))
        .await
        .expect("reconcile");
    let patches = status_patches(&requests);
    assert_eq!(
        patches.len(),
        1,
        "the changed phase is written: {patches:?}"
    );
    assert_eq!(patches[0]["status"]["phase"], json!("Starting"));
}

#[tokio::test]
async fn a_live_cluster_carries_the_driver_identity_finalizer() {
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "new")]));
    let mut fresh = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-new",
    );
    fresh.metadata.finalizers = None;
    reconcile_spark_cluster(Arc::new(fresh.clone()), ctx(client.clone()))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    let patch = finalizer_patch(&log).expect("the finalizer is patched");
    assert!(patch.contains(DRIVER_IDENTITY_FINALIZER), "{patch}");

    // The object carries it now, so the next reconcile writes nothing (quiet operator).
    let mut current = fresh;
    current.metadata.finalizers = Some(vec![DRIVER_IDENTITY_FINALIZER.into()]);
    requests.lock().expect("requests").clear();
    reconcile_spark_cluster(Arc::new(current), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    assert!(finalizer_patch(&log).is_none(), "not patched again: {log}");
}

#[tokio::test]
async fn a_deleted_cluster_prunes_the_driver_identity_and_drops_the_finalizer() {
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "old")]));
    let mut dying = cluster_with_status(
        SparkClusterState::Running,
        Some("old"),
        "spark-cluster-driver-old",
    );
    dying.metadata.deletion_timestamp = Some(Time(k8s_openapi::jiff::Timestamp::now()));
    let action = reconcile_spark_cluster(Arc::new(dying), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    for path in [
        "/serviceaccounts/spark-cluster-driver-old",
        "/rolebindings/spark-cluster-driver-old",
    ] {
        assert!(
            log.lines()
                .any(|line| line.starts_with("DELETE") && line.contains(path)),
            "{path} is pruned: {log}"
        );
    }
    let patch = finalizer_patch(&log).expect("the finalizer is patched");
    assert!(
        patch.contains("\"finalizers\":[]"),
        "the finalizer is removed: {patch}"
    );
}

#[tokio::test]
async fn a_shared_driver_identity_is_never_pruned() {
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "new")]));
    // The shared driver belongs to every person-owned cluster: a cluster that becomes
    // group-owned must not delete it. The move cleanup may still remove the group's own
    // pre-move platform identity (stardelt/stardelt#3083 slice 5).
    let cluster = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver",
    );
    reconcile_spark_cluster(Arc::new(cluster), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        !log.lines().any(|line| {
            line.starts_with("DELETE")
                && (line.contains("/serviceaccounts/spark-cluster-driver ")
                    || line.contains("/serviceaccounts/spark-cluster-driver?")
                    || line.contains("/rolebindings/spark-cluster-driver ")
                    || line.contains("/rolebindings/spark-cluster-driver?"))
        }),
        "the shared driver is never deleted: {log}"
    );
    assert!(
        !lists_clusters(&log),
        "a shared driver needs no LIST: {log}"
    );
}

#[tokio::test]
async fn another_cluster_of_the_old_group_keeps_the_driver_identity() {
    let (client, requests) = prune_mock(cluster_list(vec![
        listed_cluster("trial", "new"),
        listed_cluster("other", "old"),
    ]));
    let cluster = cluster_with_status(
        SparkClusterState::Running,
        Some("new"),
        "spark-cluster-driver-old",
    );
    reconcile_spark_cluster(Arc::new(cluster), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    assert!(lists_clusters(&log), "the guard lists the namespace: {log}");
    // The old group's identity is kept while `other` still runs as it; the move
    // cleanup may still remove the new group's own pre-move platform identity
    // (stardelt/stardelt#3083 slice 5).
    for path in [
        "/serviceaccounts/spark-cluster-driver-old",
        "/rolebindings/spark-cluster-driver-old",
    ] {
        assert!(
            !log.lines()
                .any(|line| line.starts_with("DELETE") && line.contains(path)),
            "{path} is kept while another cluster runs as it: {log}"
        );
    }
}

#[tokio::test]
async fn a_fellow_cluster_being_deleted_does_not_keep_the_driver_identity() {
    let mut other = listed_cluster("other", "old");
    other["metadata"]["deletionTimestamp"] = json!(k8s_openapi::jiff::Timestamp::now().to_string());
    let (client, requests) = prune_mock(cluster_list(vec![listed_cluster("trial", "old"), other]));
    let mut dying = cluster_with_status(
        SparkClusterState::Running,
        Some("old"),
        "spark-cluster-driver-old",
    );
    dying.metadata.deletion_timestamp = Some(Time(k8s_openapi::jiff::Timestamp::now()));
    reconcile_spark_cluster(Arc::new(dying), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    for path in [
        "/serviceaccounts/spark-cluster-driver-old",
        "/rolebindings/spark-cluster-driver-old",
    ] {
        assert!(
            log.lines()
                .any(|line| line.starts_with("DELETE") && line.contains(path)),
            "{path} is pruned although the group's other cluster is being deleted: {log}"
        );
    }
}

#[tokio::test]
async fn running_without_a_live_object_applies_once_and_reports_starting() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    let applies = log
        .lines()
        .filter(|line| line.starts_with("PATCH") && line.contains("/sparkconnects/spc-trial"))
        .count();
    assert_eq!(applies, 1, "{log}");
    assert!(log.contains("fieldManager=stardelt-operator"), "{log}");
    assert!(log.contains("\"phase\":\"Starting\""), "{log}");
    assert!(log.contains("\"endpoint\":null"), "{log}");
}

/// The server, its ingress policy and the driver identities live in the compute namespace
/// behind a platform alias Service; the status endpoint names the alias, so Nova, the CLI
/// and the kernels see no change (stardelt/stardelt#3083 slice 5b decision 4).
#[tokio::test]
async fn the_connect_and_policy_live_in_compute_behind_a_platform_alias() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data-compute"},"status":{"state":"Running","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods/spc-trial-server") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server","namespace":"data-compute"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data-compute"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Running"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data-compute"}}"#.into(),
            )
    });
    reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    // The `SparkConnect` is applied in the compute namespace (the GET above answers there).
    assert!(
        log.lines().any(|line| line.starts_with("PATCH")
            && line.contains("/namespaces/data-compute/")
            && line.contains("/sparkconnects/spc-trial")),
        "the SparkConnect is applied in data-compute: {log}"
    );
    // The ingress policy is applied in the compute namespace, labelled — not owned.
    let policy = log
        .lines()
        .find(|line| {
            line.starts_with("PATCH") && line.contains("/networkpolicies/spc-trial-ingress")
        })
        .expect("the ingress policy is applied");
    assert!(policy.contains("/namespaces/data-compute/"), "{policy}");
    assert!(policy.contains("stardelt.io/spark-cluster"), "{policy}");
    assert!(!policy.contains("ownerReferences"), "{policy}");
    // The driver identities are applied in the compute namespace.
    assert!(
        log.lines().any(|line| line.starts_with("PATCH")
            && line.contains("/namespaces/data-compute/")
            && line.contains("/serviceaccounts/spark-cluster-driver-mobility-analytics")),
        "the group driver identity is applied in data-compute: {log}"
    );
    // The alias Service is an ExternalName into the compute namespace, in the platform one.
    let alias = log
        .lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/services/spc-trial-server"))
        .expect("the alias Service is applied");
    assert!(alias.contains("/namespaces/data/"), "{alias}");
    assert!(alias.contains("ExternalName"), "{alias}");
    assert!(
        alias.contains("spc-trial-server.data-compute.svc.cluster.local"),
        "{alias}"
    );
    assert!(alias.contains("stardelt.io/spark-alias"), "{alias}");
    // The status endpoint names the platform alias, not the compute name.
    assert!(
        log.contains("\"endpoint\":\"sc://spc-trial-server.data.svc.cluster.local:15002\""),
        "{log}"
    );
}

/// A 0.0.6 cluster still has the Spark operator's ClusterIP Service without the alias
/// label: the reconcile deletes the platform `SparkConnect` and ingress policy, reports
/// the move and requeues instead of applying anything (slice 5b decision 5). The shared
/// `identity_response` trap answers the alias read with 404, so this test carries its own
/// mock with the old Service present.
#[tokio::test]
async fn an_old_clusterip_service_moves_the_cluster_to_compute() {
    use http_body_util::BodyExt;
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        async move {
            let body_bytes = request
                .into_body()
                .collect()
                .await
                .map(|b| b.to_bytes().to_vec())
                .unwrap_or_default();
            let body = String::from_utf8_lossy(&body_bytes).to_string();
            recorder
                .lock()
                .expect("requests poisoned")
                .push(format!("{method} {path}?{query} {body}"));
            let (status, document) = if method == "GET"
                && path.contains("/services/spc-trial-server")
            {
                // The Spark operator's pre-move Service: no alias label.
                (
                        200,
                        r#"{"apiVersion":"v1","kind":"Service","metadata":{"name":"spc-trial-server","namespace":"data"}}"#.into(),
                    )
            } else if let Some(response) = identity_response(&method, &path) {
                response
            } else if method == "DELETE" {
                (
                    200,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
                )
            } else if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
                (
                        200,
                        r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                    )
            } else {
                (
                        200,
                        r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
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
    let client = Client::new(service, "stardelt");
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(10)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.lines().any(|line| line.starts_with("DELETE")
            && line.contains("/namespaces/data/sparkconnects/spc-trial")),
        "the platform SparkConnect is deleted: {log}"
    );
    assert!(
        log.lines().any(|line| line.starts_with("DELETE")
            && line.contains("/namespaces/data/")
            && line.contains("/networkpolicies/spc-trial-ingress")),
        "the platform ingress policy is deleted: {log}"
    );
    assert!(
        log.lines().any(|line| line.starts_with("DELETE")
            && line.contains("/namespaces/data/services/spc-trial-server")),
        "the platform Service is deleted directly, not left to the garbage collector: {log}"
    );
    assert!(log.contains("moving to data-compute"), "{log}");
    assert!(
        !log.lines()
            .any(|line| line.starts_with("PATCH") && line.contains("/services/spc-trial-server")),
        "the alias is not applied while the old Service exists: {log}"
    );
}

#[tokio::test]
async fn a_group_cluster_gets_its_own_public_front() {
    let mut cluster = cluster(SparkClusterState::Running);
    cluster.spec.viewers = vec!["shop".into()];
    let (client, requests) = front_mock();
    reconcile_spark_cluster(
        Arc::new(cluster),
        ctx_with_platform(client, platform_spec()),
    )
    .await
    .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    for (path, kind) in [
        ("/configmaps/spc-trial-auth", "ConfigMap"),
        ("/deployments/spc-trial-auth", "Deployment"),
        ("/services/spc-trial-auth", "Service"),
        ("/networkpolicies/spc-trial-auth-ingress", "NetworkPolicy"),
        ("/ingresses/spark-trial", "Ingress"),
    ] {
        let applied = log
            .lines()
            .find(|line| line.starts_with("PATCH") && line.contains(path))
            .unwrap_or_else(|| panic!("the {kind} {path} is applied: {log}"));
        assert!(
            applied.contains("\"kind\":\"SparkCluster\""),
            "the {kind} is owned by the cluster: {applied}"
        );
    }
    let config = log
        .lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/configmaps/spc-trial-auth"))
        .expect("the ConfigMap apply");
    for expected in [
        "spc-trial-server.data.svc.cluster.local",
        "mobility-analytics",
        "shop",
        "stardelt-admins",
    ] {
        assert!(config.contains(expected), "{expected} missing: {config}");
    }
}

#[tokio::test]
async fn a_cluster_without_a_platform_instance_gets_no_public_front() {
    let (client, requests) = front_mock();
    reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    for path in [
        "/configmaps/spc-trial-auth",
        "/deployments/spc-trial-auth",
        "/services/spc-trial-auth",
        "/networkpolicies/spc-trial-auth-ingress",
        "/ingresses/spark-trial",
    ] {
        assert!(
            !log.contains(path),
            "{path} must not be applied without an instance: {log}"
        );
    }
}

#[tokio::test]
async fn a_refused_spark_connect_is_reported_as_failed() {
    // operator#783: an apply that fails before the first status write must still leave the
    // reason in `status.message`, not an empty status.
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkconnects/spc-trial") {
            return (
                    403,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"admission webhook \"validate-sparkoperator-k8s-io-v1alpha1-sparkconnect.sparkoperator.k8s.io\" denied the request: sparkConf key \"spark.kubernetes.authenticate.executor.serviceAccountName\" is not allowed: configure the service account via the CRD spec instead","reason":"Forbidden","code":403}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    let reported = log
        .lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/sparkclusters/trial/status"))
        .unwrap_or_else(|| panic!("no status written: {log}"));
    assert!(reported.contains("\"phase\":\"Failed\""), "{reported}");
    assert!(
        reported.contains("configure the service account via the CRD spec instead"),
        "{reported}"
    );
}

#[tokio::test]
async fn a_transient_apply_failure_is_retried() {
    // operator#788: a 5xx (a webhook with no endpoints) is recovered from by retrying, so the
    // cluster must not sit `Failed` until the object changes.
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkconnects/spc-trial") {
            return (
                    500,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"Internal error occurred: failed calling webhook \"mutate-sparkconnects.sparkoperator.k8s.io\": no endpoints available for service \"spark-operator-webhook-svc\"","reason":"InternalError","code":500}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    let reported = log
        .lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/sparkclusters/trial/status"))
        .unwrap_or_else(|| panic!("no status written: {log}"));
    assert!(reported.contains("\"phase\":\"Failed\""), "{reported}");
    assert!(reported.contains("no endpoints available"), "{reported}");
}

#[tokio::test]
async fn a_refused_ingress_policy_is_reported_as_failed() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    403,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"networkpolicies.networking.k8s.io \"spc-trial-ingress\" is forbidden","reason":"Forbidden","code":403}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    let reported = log
        .lines()
        .find(|line| line.starts_with("PATCH") && line.contains("/sparkclusters/trial/status"))
        .unwrap_or_else(|| panic!("no status written: {log}"));
    assert!(reported.contains("\"phase\":\"Failed\""), "{reported}");
    assert!(
        reported.contains("networkpolicies.networking.k8s.io"),
        "{reported}"
    );
    assert!(
        !log.lines()
            .any(|line| line.starts_with("PATCH") && line.contains("/sparkconnects/spc-trial")),
        "the SparkConnect must not be applied after the policy was refused: {log}"
    );
}

#[tokio::test]
async fn running_applies_the_ingress_policy() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
        .await
        .expect("reconcile");
    let log = requests.lock().expect("requests").join("\n");
    let applied = log
        .lines()
        .find(|line| {
            line.starts_with("PATCH") && line.contains("/networkpolicies/spc-trial-ingress")
        })
        .unwrap_or_else(|| panic!("no ingress policy applied: {log}"));
    assert!(
        applied.contains("fieldManager=stardelt-operator"),
        "{applied}"
    );
}

#[tokio::test]
async fn a_live_running_server_reports_running_with_an_endpoint() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"},"status":{"state":"Running","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods/spc-trial-server") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server","namespace":"data"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Running"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    // A Running cluster is the 300 s resync now that the `SparkConnect` is watched (ticket #497).
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Running\""), "{log}");
    assert!(
        log.contains("\"endpoint\":\"sc://spc-trial-server.data.svc.cluster.local:15002\""),
        "{log}"
    );
    assert!(log.contains("\"startedAt\":\"20"), "{log}");
    // The driver pod carries no app selector, so the idle clock is not started.
    assert!(log.contains("\"lastActivityAt\":null"), "{log}");
}

#[tokio::test]
async fn a_server_pod_in_crashloopbackoff_is_not_running() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"},"status":{"state":"Running","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods/spc-trial-server") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server","namespace":"data"},"status":{"conditions":[],"containerStatuses":[{"name":"spark-kubernetes-driver","state":{"waiting":{"reason":"CrashLoopBackOff"}}}]}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Starting\""), "{log}");
    assert!(log.contains("\"endpoint\":null"), "{log}");
    assert!(
        log.contains("the server pod spc-trial-server is not ready (CrashLoopBackOff)"),
        "{log}"
    );
}

/// #2090: the SparkConnect is `spc-<cluster>`, so a dead server pod must delete
/// `spc-trial` — not `spc-spc-trial-server`, which does not exist and 404s.
#[tokio::test]
async fn a_dead_server_pod_deletes_the_connect_and_says_so() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "DELETE" && path.contains("/sparkconnects/") {
            return (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            );
        }
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"},"status":{"state":"NotReady","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods/spc-trial-server") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server","namespace":"data"},"status":{"conditions":[],"containerStatuses":[{"name":"spark-kubernetes-driver","state":{"terminated":{"exitCode":137,"reason":"Error","finishedAt":"2026-01-01T00:00:00Z"}}}]}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Starting"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"}}"#.into(),
            )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    let deletes: Vec<&str> = log
        .lines()
        .filter(|line| line.starts_with("DELETE") && line.contains("/sparkconnects/"))
        .collect();
    assert_eq!(deletes.len(), 1, "{log}");
    assert!(
        deletes[0].contains("/sparkconnects/spc-trial?"),
        "the SparkConnect is deleted by its own name: {log}"
    );
    let patches = status_patches(&requests);
    assert!(
        patches.iter().any(|p| p["status"]["message"]
            == json!("the server pod spc-trial-server exited with 137; recreating the server")),
        "{patches:?}"
    );
}

#[tokio::test]
async fn stopped_with_a_live_object_deletes_it_and_reports_stopping() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "DELETE" && path.contains("/sparkconnects/spc-trial") {
            return (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12"},"status":{"phase":"Stopping"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Stopped)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(10)));
    let log = requests.lock().expect("requests").join("\n");
    let deletes = log
        .lines()
        .filter(|line| line.starts_with("DELETE") && line.contains("/sparkconnects/spc-trial"))
        .count();
    assert_eq!(deletes, 1, "{log}");
    assert!(log.contains("\"phase\":\"Stopping\""), "{log}");
}

#[tokio::test]
async fn stopped_without_a_live_object_reports_stopped() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "DELETE" && path.contains("/sparkconnects/spc-trial") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12"},"status":{"phase":"Stopped"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Stopped)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Stopped\""), "{log}");
    assert!(log.contains("\"endpoint\":null"), "{log}");
    assert!(log.contains("\"startedAt\":null"), "{log}");
}

#[tokio::test]
async fn an_unknown_runtime_reports_failed_with_the_message() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{}"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-9.9-py3.99"},"status":{"phase":"Failed"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let mut c = cluster(SparkClusterState::Running);
    c.spec.runtime = "spark-9.9-py3.99".into();
    let action = reconcile_spark_cluster(Arc::new(c), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("unknown runtime spark-9.9-py3.99; known: spark-4.0-py3.12"),
        "{log}"
    );
    assert!(log.contains("\"phase\":\"Failed\""), "{log}");
    assert!(
        !log.contains("/sparkconnects/"),
        "nothing is applied: {log}"
    );
}

#[tokio::test]
async fn a_missing_catalogue_reports_failed() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let action =
        reconcile_spark_cluster(Arc::new(cluster(SparkClusterState::Running)), ctx(client))
            .await
            .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("the runtime catalogue stardelt-spark-runtimes is missing"),
        "{log}"
    );
    assert!(log.contains("\"phase\":\"Failed\""), "{log}");
}

#[tokio::test]
async fn a_connection_ref_reports_failed() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let mut c = cluster(SparkClusterState::Running);
    c.spec.env = vec![SparkEnvVar {
        name: "TOKEN".into(),
        value: None,
        connection_ref: Some(ConnectionKeyRef {
            name: "store".into(),
            key: "token".into(),
        }),
    }];
    let action = reconcile_spark_cluster(Arc::new(c), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("connectionRef is not supported yet (internal#161 slice 7)"),
        "{log}"
    );
    assert!(log.contains("\"phase\":\"Failed\""), "{log}");
}

#[tokio::test]
async fn an_invalid_cluster_reports_failed_before_touching_the_catalogue() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Failed"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let mut c = cluster(SparkClusterState::Running);
    c.spec.spark_conf.insert(
        "spark.kubernetes.authenticate.driver.serviceAccountName".to_string(),
        "admin".to_string(),
    );
    let action = reconcile_spark_cluster(Arc::new(c), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::await_change());
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("is managed by the platform"), "{log}");
    assert!(!log.contains("/configmaps/"), "{log}");
}

const NOW: &str = "2026-11-09T12:00:00Z";

/// The wiring around the pure decision: an idle Running cluster is patched to `Stopped`
/// and gets one `IdleStop` event.
#[tokio::test]
async fn an_idle_running_cluster_is_stopped_with_an_event() {
    let old = {
        let now = k8s_openapi::jiff::Timestamp::now();
        (now - std::time::Duration::from_secs(2 * 60 * 60)).to_string()
    };
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods/spc-trial-server-abc") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server-abc","namespace":"data","labels":{"spark-app-selector":"app-1"}},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods") {
            return (
                200,
                r#"{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}"#.into(),
            );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"},"status":{"state":"Running","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server-abc"}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Running"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let mut c = cluster(SparkClusterState::Running);
    c.status = Some(crate::crd::SparkClusterStatus {
        phase: "Running".into(),
        last_activity_at: Some(old.clone()),
        ..Default::default()
    });
    let action = reconcile_spark_cluster(Arc::new(c), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(10)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("PATCH /apis/stardelt.io/v1alpha1/namespaces/data/sparkclusters/trial")
            && log.contains(r#""spec":{"state":"Stopped"}"#),
        "{log}"
    );
    assert!(log.contains("POST") && log.contains("/events"), "{log}");
    assert!(log.contains("\"reason\":\"IdleStop\""), "{log}");

    // A busy cluster is not stopped and keeps the idle clock fresh.
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/configmaps/stardelt-spark-runtimes") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-spark-runtimes","namespace":"data"},"data":{"spark-4.0-py3.12":"{\"image\":\"ghcr.io/example/spark@sha256:runtime\",\"sparkVersion\":\"4.0.1\",\"serviceAccount\":\"spark-runtime\",\"sparkConf\":{}}"}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods/spc-trial-server-abc") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"spc-trial-server-abc","namespace":"data","labels":{"spark-app-selector":"app-1"}},"status":{"conditions":[{"type":"Ready","status":"True"}]}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[{"metadata":{"name":"spc-trial-server-abc-exec-1","namespace":"data","labels":{"spark-role":"executor"}}}]}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkconnects/spc-trial") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1alpha1","kind":"SparkConnect","metadata":{"name":"spc-trial","namespace":"data"},"status":{"state":"Running","server":{"serviceName":"spc-trial-server","podName":"spc-trial-server-abc"}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/networkpolicies/") {
            return (
                    200,
                    r#"{"apiVersion":"networking.k8s.io/v1","kind":"NetworkPolicy","metadata":{"name":"spc-trial-ingress","namespace":"data"}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/sparkclusters/trial") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"SparkCluster","metadata":{"name":"trial","namespace":"data"},"spec":{"owner":{"group":"mobility-analytics"},"runtime":"spark-4.0-py3.12","state":"Running"},"status":{"phase":"Running"}}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let mut c = cluster(SparkClusterState::Running);
    c.status = Some(crate::crd::SparkClusterStatus {
        phase: "Running".into(),
        last_activity_at: Some(old.clone()),
        ..Default::default()
    });
    let action = reconcile_spark_cluster(Arc::new(c), ctx(client))
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(!log.contains("\"state\":\"Stopped\""), "{log}");
    assert!(!log.contains("/events"), "{log}");
    assert!(log.contains("\"lastActivityAt\":\"20"), "{log}");
}

fn now() -> k8s_openapi::jiff::Timestamp {
    NOW.parse().unwrap()
}

#[test]
fn an_active_cluster_without_history_records_now() {
    let decision = idle_decision(None, true, 60, now());
    assert_eq!(decision.last_activity_at, Some(now().to_string()));
    assert!(!decision.stop);
}

#[test]
fn an_active_cluster_keeps_a_fresh_heartbeat() {
    let decision = idle_decision(Some("2026-11-09T11:58:00Z"), true, 60, now());
    assert_eq!(
        decision.last_activity_at,
        Some("2026-11-09T11:58:00Z".to_string())
    );
    assert!(!decision.stop);
}

#[test]
fn an_active_cluster_refreshes_a_stale_heartbeat() {
    let decision = idle_decision(Some("2026-11-09T11:54:00Z"), true, 60, now());
    assert_eq!(decision.last_activity_at, Some(now().to_string()));
    assert!(!decision.stop);
}

#[test]
fn the_first_idle_poll_starts_the_clock() {
    let decision = idle_decision(None, false, 60, now());
    assert_eq!(decision.last_activity_at, Some(now().to_string()));
    assert!(!decision.stop);
}

#[test]
fn idle_below_the_threshold_does_not_stop() {
    let decision = idle_decision(Some("2026-11-09T11:01:00Z"), false, 60, now());
    assert_eq!(
        decision.last_activity_at,
        Some("2026-11-09T11:01:00Z".to_string())
    );
    assert!(!decision.stop);
}

#[test]
fn idle_at_the_threshold_stops() {
    let decision = idle_decision(Some("2026-11-09T11:00:00Z"), false, 60, now());
    assert!(decision.stop);
}

#[test]
fn zero_minutes_never_stops() {
    let decision = idle_decision(Some("2026-11-09T02:00:00Z"), false, 0, now());
    assert!(!decision.stop);
}

#[test]
fn a_malformed_stored_timestamp_is_treated_as_no_history() {
    let decision = idle_decision(Some("not a timestamp"), false, 60, now());
    assert_eq!(decision.last_activity_at, Some(now().to_string()));
    assert!(!decision.stop);
}
