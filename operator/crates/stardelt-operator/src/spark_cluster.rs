//! A `SparkCluster` (internal#161): the Spark Operator's `SparkConnect` server that runs it.
//!
//! The operator only translates. When `spec.state` is `Running` it applies one `SparkConnect`;
//! when it is `Stopped` it deletes that object again. The pods belong to the Spark Operator.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::{
    ConfigMap, Event, EventSource, ObjectReference, Pod, Service, ServiceAccount,
};
use k8s_openapi::api::networking::v1::NetworkPolicy;
use k8s_openapi::api::rbac::v1::RoleBinding;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{OwnerReference, Time};
use kube::ResourceExt;
use kube::api::{
    Api, DynamicObject, ListParams, ObjectMeta, Patch, PatchParams, PostParams, TypeMeta,
};
use kube::runtime::controller::Action;
use kube::runtime::reflector::ObjectRef;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::controller::Context;
use crate::crd::{IdentityMode, SparkCluster, SparkClusterSize, SparkClusterSpec};
use crate::objects::{self, FIELD_MANAGER};

/// The ConfigMap that carries the runtimes the platform ships (slice 4 of internal#161).
pub const RUNTIME_CATALOGUE: &str = "stardelt-spark-runtimes";

/// One runtime entry of the catalogue: the image, the Spark version and the service account.
#[derive(Debug, Clone, Deserialize)]
pub struct RuntimeEntry {
    pub image: String,
    #[serde(rename = "sparkVersion")]
    pub spark_version: String,
    #[serde(rename = "serviceAccount")]
    pub service_account: String,
    #[serde(default, rename = "sparkConf")]
    pub spark_conf: BTreeMap<String, String>,
}

/// Read one runtime from the catalogue ConfigMap. A ConfigMap without data, or without the
/// requested key, is an error the controller reports as `Failed`.
pub fn runtime_entry(cm: &ConfigMap, runtime: &str) -> Result<RuntimeEntry, String> {
    let Some(data) = cm.data.as_ref() else {
        return Err(format!(
            "the runtime catalogue {RUNTIME_CATALOGUE} is missing"
        ));
    };
    let Some(value) = data.get(runtime) else {
        let known = data.keys().cloned().collect::<Vec<_>>().join(", ");
        return Err(format!("unknown runtime {runtime}; known: {known}"));
    };
    serde_json::from_str(value).map_err(|e| format!("runtime {runtime} is not valid JSON: {e}"))
}

/// The numbers of a size class: driver cores and memory, executor cores and memory, and the
/// maximum number of executors.
pub fn preset(size: SparkClusterSize) -> (i32, &'static str, i32, &'static str, i32) {
    match size {
        SparkClusterSize::Small => (1, "2Gi", 1, "2Gi", 2),
        SparkClusterSize::Medium => (2, "4Gi", 2, "4Gi", 4),
        SparkClusterSize::Large => (4, "8Gi", 4, "8Gi", 8),
    }
}

/// The Spark operator's webhook wants Spark's own unit (`2g`, `512m`), not a Kubernetes
/// quantity (`2Gi`, `512Mi`). The suffixes mean the same binary multiples.
fn webhook_memory(quantity: &str) -> Result<String, String> {
    if let Some(number) = quantity.strip_suffix("Gi") {
        Ok(format!("{number}g"))
    } else if let Some(number) = quantity.strip_suffix("Mi") {
        Ok(format!("{number}m"))
    } else {
        Err(format!(
            "unsupported memory unit in `{quantity}`; use Mi or Gi"
        ))
    }
}

fn labels(name: &str, platform: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "app.kubernetes.io/managed-by".to_string(),
            FIELD_MANAGER.to_string(),
        ),
        (
            crate::spark::SPARK_CLUSTER_LABEL.to_string(),
            name.to_string(),
        ),
        (
            crate::spark::SPARK_CLUSTER_NAMESPACE_LABEL.to_string(),
            platform.to_string(),
        ),
    ])
}

/// The `SparkCluster` a `SparkConnect` belongs to, by the labels the reconcile writes
/// (stardelt/stardelt#3083 slice 5). The connect lives in the compute namespace while the
/// cluster lives in the platform namespace, so the owner reference cannot cross over and the
/// label `stardelt.io/spark-cluster-namespace` names the cluster's namespace. A connect
/// without the labels (a 0.0.6 leftover, or one somebody applied by hand) maps back through
/// its own namespace, so it still wakes its cluster while the name matches.
pub(crate) fn cluster_of_connect(connect: &DynamicObject) -> Option<ObjectRef<SparkCluster>> {
    let name = connect
        .metadata
        .labels
        .as_ref()?
        .get(crate::spark::SPARK_CLUSTER_LABEL)?
        .clone();
    let namespace = connect
        .metadata
        .labels
        .as_ref()
        .and_then(|labels| {
            labels
                .get(crate::spark::SPARK_CLUSTER_NAMESPACE_LABEL)
                .cloned()
        })
        .or_else(|| connect.metadata.namespace.clone())?;
    Some(ObjectRef::new(&name).within(&namespace))
}

/// Where a `SparkCluster` driver reads its catalog token: the projected volume's mount path.
/// The client names the file (`rest.auth.token-file`) and reads it per request, so a rotation
/// needs no restart (#492, #769).
pub const CATALOG_TOKEN_MOUNT: &str = "/var/run/secrets/stardelt-catalog";
/// The audience the catalog's Kubernetes authentication verifies
/// (`LAKEKEEPER__KUBERNETES_AUTHENTICATION_AUDIENCE` in `platform/helm-values/lakekeeper.yaml`,
/// twin `operator/crates/stardelt-operator/values/lakekeeper.yaml`). The OIDC audience
/// `lakekeeper` is a different token type and is refused on a ServiceAccount token (#538).
pub const CATALOG_TOKEN_AUDIENCE: &str = "stardelt-catalog-workload";

/// The `SparkConnect` a `SparkCluster` becomes. Pure: no client, no cluster state.
/// The driver also carries a projected ServiceAccount token with audience `stardelt-catalog-workload` at
/// /var/run/secrets/stardelt-catalog, an identity that gives no Kubernetes rights (#492).
///
/// `platform` is the `SparkCluster`'s namespace; `compute` is
/// `spark::compute_namespace(platform)`, where the object lives. The labels name the cluster
/// (slice 5); there is deliberately no owner reference, because the garbage collector treats a
/// namespaced owner in another namespace as absent and deletes the dependent.
pub fn spark_connect(
    name: &str,
    platform: &str,
    compute: &str,
    spec: &SparkClusterSpec,
    runtime: &RuntimeEntry,
) -> Result<DynamicObject, String> {
    let (driver_cores, driver_mem, exec_cores, exec_mem, max_executors) = preset(spec.size);
    let driver_cores = spec
        .driver
        .as_ref()
        .and_then(|d| d.cores)
        .unwrap_or(driver_cores);
    let driver_mem = spec
        .driver
        .as_ref()
        .and_then(|d| d.memory.clone())
        .unwrap_or_else(|| driver_mem.to_string());
    let exec_cores = spec
        .executor
        .as_ref()
        .and_then(|e| e.cores)
        .unwrap_or(exec_cores);
    let exec_mem = spec
        .executor
        .as_ref()
        .and_then(|e| e.memory.clone())
        .unwrap_or_else(|| exec_mem.to_string());
    let driver_mem = webhook_memory(&driver_mem)?;
    let exec_mem = webhook_memory(&exec_mem)?;
    let max_executors = spec.max_executors.unwrap_or(max_executors);

    let mut env = Vec::new();
    for var in &spec.env {
        if var.connection_ref.is_some() {
            return Err("connectionRef is not supported yet (internal#161 slice 7)".to_string());
        }
        if let Some(value) = &var.value {
            env.push(json!({ "name": var.name, "value": value }));
        }
    }

    let mut spark_conf = runtime.spark_conf.clone();
    for (key, value) in &spec.spark_conf {
        spark_conf.insert(key.clone(), value.clone());
    }
    spark_conf.insert(
        "spark.kubernetes.namespace".to_string(),
        compute.to_string(),
    );
    let image = spec.image.clone().unwrap_or_else(|| runtime.image.clone());

    let driver_sa = spec
        .owner
        .group
        .as_deref()
        .map(crate::spark::cluster_driver_for)
        .unwrap_or_else(|| crate::spark::CLUSTER_DRIVER.to_string());

    Ok(DynamicObject {
        types: Some(TypeMeta {
            api_version: "sparkoperator.k8s.io/v1alpha1".into(),
            kind: "SparkConnect".into(),
        }),
        metadata: ObjectMeta {
            name: Some(format!("spc-{name}")),
            namespace: Some(compute.to_string()),
            labels: Some(labels(name, platform)),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "sparkVersion": runtime.spark_version,
                "image": image,
                "sparkConf": spark_conf,
                "dynamicAllocation": {
                    "enabled": true,
                    "minExecutors": 0,
                    "maxExecutors": max_executors,
                },
                "server": {
                    "cores": driver_cores,
                    "memory": driver_mem,
                    "template": {
                        "spec": {
                            "serviceAccountName": driver_sa,
                            "securityContext": {
                                "runAsNonRoot": true,
                                "runAsUser": 185,
                                "fsGroup": 185,
                                "seccompProfile": {"type": "RuntimeDefault"}
                            },
                            "volumes": [{
                                "name": "catalog-token",
                                "projected": {
                                    "sources": [{
                                        "serviceAccountToken": {
                                            "audience": CATALOG_TOKEN_AUDIENCE,
                                            "expirationSeconds": 3600,
                                            "path": "token",
                                        }
                                    }]
                                }
                            }],
                            "containers": [{
                                "name": "spark-kubernetes-driver",
                                "env": env,
                                "securityContext": {
                                    "allowPrivilegeEscalation": false,
                                    "capabilities": {"drop": ["ALL"]}
                                },
                                "volumeMounts": [{
                                    "name": "catalog-token",
                                    "mountPath": CATALOG_TOKEN_MOUNT,
                                    "readOnly": true,
                                }],
                            }],
                        }
                    }
                },
                "executor": {
                    "cores": exec_cores,
                    "memory": exec_mem,
                    "instances": 0,
                    "template": {
                        "spec": {
                            // The executors run user code and keep the runtime's token-less
                            // ServiceAccount (platform#1096); the driver creates the executor
                            // pods (operator#773). The Spark operator's webhook refuses this
                            // identity inside sparkConf, so it belongs in this template.
                            "serviceAccountName": runtime.service_account.clone(),
                            "securityContext": {
                                "runAsNonRoot": true,
                                "runAsUser": 185,
                                "fsGroup": 185,
                                "seccompProfile": {"type": "RuntimeDefault"}
                            },
                            "containers": [{
                                "name": "spark-kubernetes-executor",
                                "env": env,
                                "securityContext": {
                                    "allowPrivilegeEscalation": false,
                                    "capabilities": {"drop": ["ALL"]}
                                },
                            }],
                        }
                    }
                },
            }
        }),
    })
}

fn owner_reference(cluster: &SparkCluster) -> OwnerReference {
    OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "SparkCluster".into(),
        name: cluster.name_any(),
        uid: cluster.uid().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(r) if r.code == 404)
}

fn is_invalid(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(r) if r.code == 422)
}

/// Remove a group's driver identity once nothing uses it (#493, #1112).
///
/// `spark-cluster-driver-<group>` and its RoleBinding are applied per cluster and no object
/// owns them, so a cluster whose owner group changes — and a deleted cluster — would leave
/// them behind. Only the group driver is ever removed: the shared `spark-cluster-driver`
/// belongs to every person-owned cluster. Another live `SparkCluster` of the same group keeps
/// the identity, because both run as it.
async fn prune_driver_identity(
    client: &kube::Client,
    clusters: &Api<SparkCluster>,
    namespace: &str,
    cluster: &str,
    group: &str,
) -> Result<(), kube::Error> {
    let driver = crate::spark::cluster_driver_for(group);
    if driver == crate::spark::CLUSTER_DRIVER {
        return Ok(());
    }
    let users = clusters.list(&Default::default()).await?;
    if users.items.iter().any(|other| {
        other.name_any() != cluster
            && other.metadata.deletion_timestamp.is_none()
            && other.spec.owner.group.as_deref() == Some(group)
    }) {
        return Ok(());
    }
    match Api::<ServiceAccount>::namespaced(client.clone(), namespace)
        .delete(&driver, &Default::default())
        .await
    {
        Ok(_) => {}
        Err(e) if is_not_found(&e) => {}
        Err(e) => return Err(e),
    }
    match Api::<RoleBinding>::namespaced(client.clone(), namespace)
        .delete(&driver, &Default::default())
        .await
    {
        Ok(_) => {}
        Err(e) if is_not_found(&e) => {}
        Err(e) => return Err(e),
    }
    tracing::info!(cluster = %cluster, %namespace, driver = %driver, "spark cluster driver identity removed");
    Ok(())
}

/// The driver identity is not owned by the cluster, so somebody must remove it after the
/// object is gone; this finalizer keeps the object readable until `prune_driver_identity` ran.
const DRIVER_IDENTITY_FINALIZER: &str = "stardelt.io/driver-identity";

/// Replace `metadata.finalizers` with exactly `finalizers` (a merge patch replaces the whole
/// list, so it never appends a duplicate).
async fn patch_spark_cluster_finalizers(
    clusters: &Api<SparkCluster>,
    cluster: &SparkCluster,
    finalizers: Vec<String>,
) -> Result<(), kube::Error> {
    clusters
        .patch(
            &cluster.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({ "metadata": { "finalizers": finalizers } })),
        )
        .await?;
    Ok(())
}

/// Add the finalizer when it is missing; a cluster that already carries it is not patched again.
async fn ensure_driver_identity_finalizer(
    clusters: &Api<SparkCluster>,
    cluster: &SparkCluster,
) -> Result<(), kube::Error> {
    if cluster
        .finalizers()
        .iter()
        .any(|f| f == DRIVER_IDENTITY_FINALIZER)
    {
        return Ok(());
    }
    let mut finalizers = cluster.finalizers().to_vec();
    finalizers.push(DRIVER_IDENTITY_FINALIZER.to_string());
    patch_spark_cluster_finalizers(clusters, cluster, finalizers).await
}

/// Remove the finalizer so the API server can finish the deletion.
async fn remove_driver_identity_finalizer(
    clusters: &Api<SparkCluster>,
    cluster: &SparkCluster,
) -> Result<(), kube::Error> {
    if !cluster
        .finalizers()
        .iter()
        .any(|f| f == DRIVER_IDENTITY_FINALIZER)
    {
        return Ok(());
    }
    let finalizers: Vec<String> = cluster
        .finalizers()
        .iter()
        .filter(|f| *f != DRIVER_IDENTITY_FINALIZER)
        .cloned()
        .collect();
    patch_spark_cluster_finalizers(clusters, cluster, finalizers).await
}

/// The `status` half of the merge patch. Absent values are written as JSON `null` so a merge
/// patch clears them instead of leaving the previous value (see operator#362).
fn status_value(
    phase: &str,
    endpoint: Option<&str>,
    started_at: Option<&str>,
    last_activity_at: Option<&str>,
    message: Option<&str>,
    generation: Option<i64>,
) -> serde_json::Value {
    json!({
        "phase": phase,
        "endpoint": endpoint,
        "startedAt": started_at,
        "lastActivityAt": last_activity_at,
        "message": message,
        "observedGeneration": generation,
    })
}

/// `status_value` plus the driver's catalog identity (#493): only this write sets the two
/// fields, so every later merge patch leaves them as they are.
fn status_with_identity(
    mut status: serde_json::Value,
    account: &ServiceAccount,
) -> serde_json::Value {
    status["driverServiceAccount"] = json!(account.metadata.name);
    if let Some(uid) = account
        .metadata
        .uid
        .as_deref()
        .filter(|uid| !uid.is_empty())
    {
        status["workloadIdentity"] = json!(format!("kubernetes~{uid}"));
    }
    status
}

async fn patch_status(
    clusters: &Api<SparkCluster>,
    name: &str,
    status: serde_json::Value,
) -> Result<(), kube::Error> {
    clusters
        .patch_status(
            name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": status })),
        )
        .await?;
    crate::metrics::record_status_write("spark_cluster");
    Ok(())
}

/// What to do after an apply failed: retry a failure the API server can recover from (5xx,
/// transport, TLS, timeout), wait for a human on a denial (4xx). A `SparkCluster` used to stay
/// `Failed` until the object changed, because every branch returned `await_change`
/// (stardelt-platform#1511: a webhook with no endpoints).
fn action_after_failure(e: &kube::Error) -> Action {
    let retry = match e {
        kube::Error::Api(response) => response.code >= 500,
        _ => true,
    };
    if retry {
        Action::requeue(Duration::from_secs(30))
    } else {
        Action::await_change()
    }
}

/// The phase of a live `SparkConnect`, from its `status.state`.
fn phase_from_state(state: Option<&str>) -> &'static str {
    match state.map(str::to_ascii_lowercase).as_deref() {
        Some("running") | Some("ready") => "Running",
        Some("failed") => "Failed",
        _ => "Starting",
    }
}

/// The phase and the message of a `SparkCluster`, from the SparkConnect's `status.state`
/// **and** its server pod. The Spark operator sets `state: Running` from a one-second
/// readiness sample, so it says Running for a pod in `CrashLoopBackOff` (platform#1482,
/// operator#773). A cluster is Running only while its server pod's `Ready` condition is
/// `True`; the waiting reason goes into `status.message`.
fn phase_and_message(
    state: Option<&str>,
    server_pod: Option<&str>,
    pod: Option<&Pod>,
) -> (&'static str, Option<String>) {
    let phase = phase_from_state(state);
    if phase != "Running" {
        return (phase, None);
    }
    let Some(name) = server_pod else {
        return (
            "Starting",
            Some("the server pod is not there yet".to_string()),
        );
    };
    let Some(pod) = pod else {
        return (
            "Starting",
            Some(format!("the server pod {name} is not readable yet")),
        );
    };
    let ready = pod
        .status
        .as_ref()
        .and_then(|s| s.conditions.as_ref())
        .is_some_and(|cs| cs.iter().any(|c| c.type_ == "Ready" && c.status == "True"));
    if ready {
        return ("Running", None);
    }
    let reason = pod
        .status
        .as_ref()
        .and_then(|s| s.container_statuses.as_ref())
        .and_then(|cs| {
            cs.iter()
                .find_map(|c| c.state.as_ref()?.waiting.as_ref().map(|w| w.reason.clone()))
        })
        .flatten()
        .unwrap_or_else(|| "not ready".to_string());
    (
        "Starting",
        Some(format!("the server pod {name} is not ready ({reason})")),
    )
}

/// How long a server pod must have been dead before its `SparkConnect` is recreated. A
/// crash-looping driver restarts more often than this, so it is not recreated on every poll.
pub const DRIVER_DEAD_GRACE_SECS: i64 = 300;

/// The exit code of the server pod's container when that container has terminated and the pod
/// has been dead for at least [`DRIVER_DEAD_GRACE_SECS`]; `None` while it runs, waits, or died
/// recently.
fn dead_driver(pod: &Pod, now: k8s_openapi::jiff::Timestamp) -> Option<i32> {
    pod.status
        .as_ref()?
        .container_statuses
        .as_ref()?
        .iter()
        .find_map(|c| {
            let terminated = c.state.as_ref()?.terminated.as_ref()?;
            let finished = terminated.finished_at.as_ref()?.0.as_second();
            (now.as_second() - finished >= DRIVER_DEAD_GRACE_SECS).then_some(terminated.exit_code)
        })
}

/// The `SparkConnect` a recreate deletes and the sentence the status carries. The target is
/// the **cluster's** object (`spc-<cluster>`), never the server pod's: a pod name here deletes
/// `spc-spc-<pod>`, answers 404 and recreates nothing (#2106).
fn recreate_of(cluster: &str, server_pod: &str, code: i32) -> (String, String) {
    (
        format!("spc-{cluster}"),
        format!("the server pod {server_pod} exited with {code}; recreating the server"),
    )
}

/// How often a busy cluster refreshes `lastActivityAt`. Longer than the 60 s poll, so a
/// running job does not cause a status write per minute forever.
pub const IDLE_HEARTBEAT_SECS: i64 = 300;

/// What one idle poll writes and whether the cluster must stop. Pure: `now` is passed in,
/// like `stream_app::stream_state`.
#[derive(Debug, PartialEq, Eq)]
pub struct IdleDecision {
    pub last_activity_at: Option<String>,
    pub stop: bool,
}

pub fn idle_decision(
    last_activity_at: Option<&str>,
    active: bool,
    idle_minutes: i32,
    now: k8s_openapi::jiff::Timestamp,
) -> IdleDecision {
    let parsed = last_activity_at.and_then(|s| s.parse::<k8s_openapi::jiff::Timestamp>().ok());
    if active {
        let stale = parsed.is_none_or(|t| now.as_second() - t.as_second() >= IDLE_HEARTBEAT_SECS);
        return IdleDecision {
            last_activity_at: if stale {
                Some(now.to_string())
            } else {
                last_activity_at.map(str::to_string)
            },
            stop: false,
        };
    }
    let Some(t) = parsed else {
        // First observation with no history: start the clock here, do not stop yet.
        return IdleDecision {
            last_activity_at: Some(now.to_string()),
            stop: false,
        };
    };
    IdleDecision {
        last_activity_at: last_activity_at.map(str::to_string),
        stop: idle_minutes > 0 && now.as_second() - t.as_second() >= i64::from(idle_minutes) * 60,
    }
}

/// Whether the Spark Connect server of `name` has a live executor pod. `None` means
/// "not observable yet" (the driver or its app selector is not there), never "idle".
async fn executors_running(
    client: &kube::Client,
    namespace: &str,
    server_pod: Option<&str>,
) -> Result<Option<bool>, kube::Error> {
    let Some(server_pod) = server_pod else {
        return Ok(None);
    };
    let pods: Api<Pod> = Api::namespaced(client.clone(), namespace);
    let driver = match pods.get(server_pod).await {
        Ok(driver) => driver,
        Err(e) if is_not_found(&e) => return Ok(None),
        Err(e) => return Err(e),
    };
    let Some(selector) = driver
        .metadata
        .labels
        .as_ref()
        .and_then(|labels| labels.get("spark-app-selector"))
        .cloned()
    else {
        return Ok(None);
    };
    let executors = pods
        .list(&ListParams::default().labels(&format!(
            "spark-role=executor,spark-app-selector={selector}"
        )))
        .await?;
    Ok(Some(
        executors
            .items
            .iter()
            .any(|pod| pod.metadata.deletion_timestamp.is_none()),
    ))
}

fn endpoint_for(server_name: Option<&str>, name: &str, namespace: &str) -> String {
    let service = server_name
        .map(str::to_string)
        .unwrap_or_else(|| format!("spc-{name}-server"));
    format!("sc://{service}.{namespace}.svc.cluster.local:15002")
}

/// The per-cluster public front (stardelt/stardelt#1826 slice 1): one token-checking Envoy in
/// front of the cluster's own server, admitting the owner group, `spec.viewers` and the
/// instance's admin group. A person-owned cluster, or one whose namespace has no
/// `PlatformInstance` or an anonymous instance, keeps today's in-cluster-only path.
#[allow(clippy::too_many_arguments)]
async fn apply_cluster_front(
    ctx: &Context,
    clusters: &Api<SparkCluster>,
    cluster: &SparkCluster,
    name: &str,
    namespace: &str,
    spec: &SparkClusterSpec,
    group: &str,
    generation: Option<i64>,
) -> Result<Option<Action>, kube::Error> {
    let instance = crate::principal_keycloak::platform_instance_for_namespace(ctx, namespace)
        .await
        .ok()
        .flatten();
    let Some(instance) = instance else {
        tracing::info!(
            cluster = %name,
            %namespace,
            "spark cluster has no platform instance in its namespace; no public front"
        );
        return Ok(None);
    };
    if instance.spec.identity.mode == IdentityMode::None {
        tracing::info!(
            cluster = %name,
            %namespace,
            "spark cluster's platform instance has no identity provider; no public front"
        );
        return Ok(None);
    }
    let issuer = crate::identity::issuer_url(&instance.spec).ok().flatten();
    let jwks = crate::identity::jwks_uri(&instance.spec).ok().flatten();
    let (Some(issuer), Some(jwks)) = (issuer, jwks) else {
        tracing::info!(
            cluster = %name,
            %namespace,
            "spark cluster's platform instance names no issuer or JWKS; no public front"
        );
        return Ok(None);
    };
    let audience = if instance.spec.identity.mode == IdentityMode::External {
        instance
            .spec
            .identity
            .api_audience
            .clone()
            .unwrap_or_default()
    } else {
        "spark-connect".to_string()
    };
    // The owner group first, then the viewers, then the admin group, each once.
    let mut groups: Vec<String> = Vec::new();
    for candidate in std::iter::once(group.to_string())
        .chain(spec.viewers.iter().cloned())
        .chain(std::iter::once(instance.spec.identity.admin_group.clone()))
    {
        if !groups.contains(&candidate) {
            groups.push(candidate);
        }
    }
    let front = format!("spc-{name}-auth");
    let upstream = format!("spc-{name}-server.{namespace}.svc.cluster.local");
    let owner = owner_reference(cluster);

    let mut config = crate::spark_auth::config_map_named(
        &front,
        namespace,
        &upstream,
        &issuer,
        &jwks,
        &audience,
        instance.spec.identity.effective_group_claim(),
        &groups,
    );
    objects::own(&mut config, &owner);
    if let Err(e) = objects::apply(&ctx.client, namespace, &config, false).await {
        return fail_apply(
            clusters,
            name,
            generation,
            "the cluster front's ConfigMap",
            &e,
        )
        .await
        .map(Some);
    }

    let mut deployment = crate::spark_auth::deployment_named(&front, namespace, &front);
    objects::own(&mut deployment, &owner);
    if let Err(e) = objects::apply(&ctx.client, namespace, &deployment, false).await {
        return fail_apply(
            clusters,
            name,
            generation,
            "the cluster front's Deployment",
            &e,
        )
        .await
        .map(Some);
    }

    let mut service = crate::spark_auth::service_named(&front, namespace);
    objects::own(&mut service, &owner);
    if let Err(e) = objects::apply(&ctx.client, namespace, &service, false).await {
        return fail_apply(
            clusters,
            name,
            generation,
            "the cluster front's Service",
            &e,
        )
        .await
        .map(Some);
    }

    let mut policy = crate::spark_auth::network_policy_named(
        &front,
        namespace,
        instance.spec.ingress.effective_controller_namespace(),
    );
    objects::own(&mut policy, &owner);
    if let Err(e) = objects::apply(&ctx.client, namespace, &policy, false).await {
        return fail_apply(
            clusters,
            name,
            generation,
            "the cluster front's NetworkPolicy",
            &e,
        )
        .await
        .map(Some);
    }

    if let Some(mut ingress) = crate::ingress::spark_cluster(&instance.spec, name) {
        objects::own(&mut ingress, &owner);
        if let Err(e) = objects::apply(&ctx.client, namespace, &ingress, false).await {
            return fail_apply(
                clusters,
                name,
                generation,
                "the cluster front's Ingress",
                &e,
            )
            .await
            .map(Some);
        }
    }
    if let Some(mut route) = crate::grpc_route::spark_cluster(&instance.spec, name) {
        route.metadata.owner_references = Some(vec![owner.clone()]);
        if let Err(e) = objects::apply_dynamic(
            &ctx.client,
            namespace,
            &crate::grpc_route::resource(),
            &route,
            false,
        )
        .await
        {
            return fail_apply(
                clusters,
                name,
                generation,
                "the cluster front's GRPCRoute",
                &e,
            )
            .await
            .map(Some);
        }
    }
    Ok(None)
}

/// Patch `Failed` with a front's apply error and say what the reconciler does next.
async fn fail_apply(
    clusters: &Api<SparkCluster>,
    name: &str,
    generation: Option<i64>,
    what: &str,
    error: &kube::Error,
) -> Result<Action, kube::Error> {
    patch_status(
        clusters,
        name,
        status_value(
            "Failed",
            None,
            None,
            None,
            Some(&format!("{what}: {error}")),
            generation,
        ),
    )
    .await?;
    tracing::info!(cluster = %name, error = %error, %what, "spark cluster front not applied");
    Ok(action_after_failure(error))
}

pub async fn reconcile_spark_cluster(
    cluster: Arc<SparkCluster>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    if cluster.metadata.deletion_timestamp.is_some() {
        // The finalizer keeps the object readable, so its driver identity is pruned here while
        // `spec.owner.group` still is (#493, #1112); then the API server may finish the deletion.
        let name = cluster.name_any();
        let namespace = cluster.namespace().unwrap_or_else(|| "default".into());
        let compute = crate::spark::compute_namespace(&namespace);
        let clusters: Api<SparkCluster> = Api::namespaced(ctx.client.clone(), &namespace);
        if let Some(group) = cluster.spec.owner.group.as_deref() {
            prune_driver_identity(&ctx.client, &clusters, &namespace, &name, group).await?;
            prune_driver_identity(&ctx.client, &clusters, &compute, &name, group).await?;
        }
        // The last cluster's finalize also removes the shared `spark-cluster-driver`
        // identity in the platform namespace (#1112 slice 7): person-owned clusters all
        // run as it, and it must not linger once nothing uses it. Not-found is the
        // steady state.
        let remaining = clusters.list(&Default::default()).await?;
        if remaining.items.iter().all(|other| other.name_any() == name) {
            match Api::<ServiceAccount>::namespaced(ctx.client.clone(), &namespace)
                .delete(crate::spark::CLUSTER_DRIVER, &Default::default())
                .await
            {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
            match Api::<k8s_openapi::api::rbac::v1::Role>::namespaced(
                ctx.client.clone(),
                &namespace,
            )
            .delete(crate::spark::CLUSTER_DRIVER, &Default::default())
            .await
            {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
            match Api::<RoleBinding>::namespaced(ctx.client.clone(), &namespace)
                .delete(crate::spark::CLUSTER_DRIVER, &Default::default())
                .await
            {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }
        // The per-cluster workload objects in the compute namespace carry no owner reference
        // (a namespaced owner in another namespace is rejected), so the finalizer removes
        // them by name (stardelt/stardelt#3083 slice 5b). The platform alias Service carries
        // an owner reference to the `SparkCluster`, so the garbage collector removes it with
        // the cluster: no explicit delete here. Not-found is the steady state.
        let connects: Api<DynamicObject> = Api::namespaced_with(
            ctx.client.clone(),
            &compute,
            &objects::spark_connect_resource(),
        );
        match connects
            .delete(&format!("spc-{name}"), &Default::default())
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        let policies: Api<NetworkPolicy> = Api::namespaced(ctx.client.clone(), &compute);
        match policies
            .delete(&format!("spc-{name}-ingress"), &Default::default())
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        remove_driver_identity_finalizer(&clusters, &cluster).await?;
        return Ok(Action::await_change());
    }
    let name = cluster.name_any();
    let namespace = cluster.namespace().unwrap_or_else(|| "default".into());
    let compute = crate::spark::compute_namespace(&namespace);
    let spec = &cluster.spec;
    let generation = cluster.metadata.generation;
    let previous = cluster.status.as_ref();
    let clusters: Api<SparkCluster> = Api::namespaced(ctx.client.clone(), &namespace);
    let connects: Api<DynamicObject> = Api::namespaced_with(
        ctx.client.clone(),
        &compute,
        &objects::spark_connect_resource(),
    );

    // A live cluster carries the finalizer that keeps it readable until its driver identity is
    // pruned; one that already has it is not patched again.
    ensure_driver_identity_finalizer(&clusters, &cluster).await?;

    if let Err(message) = spec.validate(&name) {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&message), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, %message, "spark cluster is invalid");
        return Ok(Action::await_change());
    }

    // Upgrade from 0.0.6: the Spark operator's ClusterIP Service `spc-<c>-server` is still in
    // the platform namespace without the alias label (stardelt/stardelt#3083 slice 5b). Delete
    // the old `SparkConnect`, its ingress policy and its Service there, report the move, and
    // requeue; the next reconcile applies the alias. The Service is deleted directly rather
    // than waiting on the garbage collector (the old `SparkConnect` owned it). A 404, or a
    // Service carrying the alias label, means apply the alias below.
    match Api::<Service>::namespaced(ctx.client.clone(), &namespace)
        .get(&format!("spc-{name}-server"))
        .await
    {
        Ok(service) => {
            let aliased = service
                .metadata
                .labels
                .as_ref()
                .is_some_and(|labels| labels.contains_key(crate::spark::SPARK_ALIAS_LABEL));
            if !aliased {
                let platform_connects: Api<DynamicObject> = Api::namespaced_with(
                    ctx.client.clone(),
                    &namespace,
                    &objects::spark_connect_resource(),
                );
                match platform_connects
                    .delete(&format!("spc-{name}"), &Default::default())
                    .await
                {
                    Ok(_) => {}
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Err(e),
                }
                let platform_policies: Api<NetworkPolicy> =
                    Api::namespaced(ctx.client.clone(), &namespace);
                match platform_policies
                    .delete(&format!("spc-{name}-ingress"), &Default::default())
                    .await
                {
                    Ok(_) => {}
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Err(e),
                }
                // The old ClusterIP Service was owned by the deleted `SparkConnect`; remove it
                // directly so the alias apply below does not wait on the garbage collector.
                match Api::<Service>::namespaced(ctx.client.clone(), &namespace)
                    .delete(&format!("spc-{name}-server"), &Default::default())
                    .await
                {
                    Ok(_) => {}
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Err(e),
                }
                // A `Stopped` cluster stays `Stopped` through the move; only a `Running`
                // cluster reports `Starting` while its server relocates.
                let (phase, message) = match spec.state {
                    crate::crd::SparkClusterState::Stopped => {
                        ("Stopped", Some(format!("moving to {compute}")))
                    }
                    crate::crd::SparkClusterState::Running => {
                        ("Starting", Some(format!("moving to {compute}")))
                    }
                };
                patch_status(
                    &clusters,
                    &name,
                    status_value(phase, None, None, None, message.as_deref(), generation),
                )
                .await?;
                tracing::info!(cluster = %name, %namespace, compute = %compute, "spark cluster moving to the compute namespace");
                return Ok(Action::requeue(Duration::from_secs(10)));
            }
        }
        Err(e) if is_not_found(&e) => {}
        Err(e) => return Err(e),
    }

    // The compute namespace itself (`stardelt-compute`): a platform without
    // `compute.spark.enabled` never ran `ensure_spark`, and the first group cluster must not
    // start with nowhere to put its server.
    if let Err(e) = objects::apply_cluster(
        &ctx.client,
        &crate::spark::compute_namespace_object(&namespace),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster compute namespace not applied");
        return Ok(action_after_failure(&e));
    }

    // The stable address of the server (slice 5b decision 4): the alias Service in the platform
    // namespace, applied before the front whose upstream resolves through it. The platform
    // Service is garbage-collected with the `SparkCluster` (it carries an owner reference),
    // so the deletion branch below removes only the compute objects by name. Server-side
    // apply cannot change a ClusterIP Service to ExternalName in place, so a Service whose
    // type is not ExternalName is deleted once and the reconcile requeues instead of failing.
    // The upgrade block above already removes the pre-move Service; this covers a Service
    // somebody applied by hand (or a collector that has not run yet).
    match Api::<Service>::namespaced(ctx.client.clone(), &namespace)
        .get(&format!("spc-{name}-server"))
        .await
    {
        Ok(service) => {
            if service
                .spec
                .as_ref()
                .and_then(|spec| spec.type_.clone())
                .as_deref()
                != Some("ExternalName")
            {
                match Api::<Service>::namespaced(ctx.client.clone(), &namespace)
                    .delete(&format!("spc-{name}-server"), &Default::default())
                    .await
                {
                    Ok(_) => {}
                    Err(delete_err) if is_not_found(&delete_err) => {}
                    Err(delete_err) => return Err(delete_err),
                }
                tracing::info!(cluster = %name, %namespace, "spark cluster alias type change; Service deleted for recreation");
                return Ok(Action::requeue(Duration::from_secs(10)));
            }
        }
        Err(e) if is_not_found(&e) => {}
        Err(e) => return Err(e),
    }
    let mut alias = crate::spark::connect_alias_service(&name, &namespace, &compute);
    crate::objects::own(&mut alias, &owner_reference(&cluster));
    if let Err(e) = objects::apply(&ctx.client, &namespace, &alias, false).await {
        if is_invalid(&e) {
            match Api::<Service>::namespaced(ctx.client.clone(), &namespace)
                .delete(&format!("spc-{name}-server"), &Default::default())
                .await
            {
                Ok(_) => {}
                Err(delete_err) if is_not_found(&delete_err) => {}
                Err(delete_err) => return Err(delete_err),
            }
            tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster alias type change; Service deleted for recreation");
            return Ok(Action::requeue(Duration::from_secs(10)));
        }
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster alias not applied");
        return Ok(action_after_failure(&e));
    }

    // `Stopped` deletes only the compute `SparkConnect`: a pre-move platform `SparkConnect`
    // of a `Stopped` cluster is already gone, because the upgrade block above runs first.
    match spec.state {
        crate::crd::SparkClusterState::Stopped => {
            match connects
                .delete(&format!("spc-{name}"), &Default::default())
                .await
            {
                Ok(_) => {
                    patch_status(
                        &clusters,
                        &name,
                        status_value("Stopping", None, None, None, None, generation),
                    )
                    .await?;
                    tracing::info!(cluster = %name, %namespace, "spark cluster stopping");
                    return Ok(Action::requeue(Duration::from_secs(10)));
                }
                Err(e) if is_not_found(&e) => {
                    patch_status(
                        &clusters,
                        &name,
                        status_value("Stopped", None, None, None, None, generation),
                    )
                    .await?;
                    tracing::info!(cluster = %name, %namespace, "spark cluster stopped");
                    return Ok(Action::await_change());
                }
                Err(e) => return Err(e),
            }
        }
        crate::crd::SparkClusterState::Running => {}
    }

    // The identity the executors run as (#3097): token-less, no Role. Applied here as well as by
    // `provision::ensure_spark`, because a Lakehouse without `compute.spark.enabled` never creates
    // it and the first group cluster would start with no executor identity. It lives in the
    // compute namespace with the drivers and executors it serves (#3083 slice 5).
    if let Err(e) = objects::apply(
        &ctx.client,
        &compute,
        &crate::spark::executor_service_account(&compute),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster executor identity not applied");
        return Ok(action_after_failure(&e));
    }

    // The driver's identity must exist before the SparkConnect's driver pod is created.
    // It lives in the compute namespace, where the driver runs and where its Role is bound
    // (#3083 slice 5).
    let mut driver_account = match objects::apply(
        &ctx.client,
        &compute,
        &crate::spark::cluster_driver_service_account(&compute),
        false,
    )
    .await
    {
        Ok(account) => account,
        Err(e) => {
            patch_status(
                &clusters,
                &name,
                status_value("Failed", None, None, None, Some(&e.to_string()), generation),
            )
            .await?;
            tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster driver identity not applied");
            return Ok(action_after_failure(&e));
        }
    };
    if let Err(e) = objects::apply(
        &ctx.client,
        &compute,
        &crate::spark::cluster_driver_role(&compute),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster driver identity not applied");
        return Ok(action_after_failure(&e));
    }
    if let Err(e) = objects::apply(
        &ctx.client,
        &compute,
        &crate::spark::cluster_driver_role_binding(&compute),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster driver identity not applied");
        return Ok(action_after_failure(&e));
    }

    // A cluster owned by a group runs the group's own code, so it gets its own driver identity
    // bound to the shared Role (#493). A cluster owned by a person keeps the shared driver. The
    // applied object replaces the shared one above: it is the identity the driver runs as, so it
    // is the one the status names (#1102).
    if let Some(group) = spec.owner.group.as_deref() {
        driver_account = match objects::apply(
            &ctx.client,
            &compute,
            &crate::spark::group_cluster_driver_service_account(&compute, group),
            false,
        )
        .await
        {
            Ok(account) => account,
            Err(e) => {
                patch_status(
                    &clusters,
                    &name,
                    status_value("Failed", None, None, None, Some(&e.to_string()), generation),
                )
                .await?;
                tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster driver identity not applied");
                return Ok(action_after_failure(&e));
            }
        };
        if let Err(e) = objects::apply(
            &ctx.client,
            &compute,
            &crate::spark::group_cluster_driver_role_binding(&compute, group),
            false,
        )
        .await
        {
            patch_status(
                &clusters,
                &name,
                status_value("Failed", None, None, None, Some(&e.to_string()), generation),
            )
            .await?;
            tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster driver identity not applied");
            return Ok(action_after_failure(&e));
        }
        // The move (#3083 slice 5): the driver's identity now lives in the compute
        // namespace. A pre-move platform ServiceAccount/RoleBinding of the same name would
        // trip `verify-spark-driver-identity.sh` ("still lives in $NS"), so remove it once
        // the compute identity applies. The shared `spark-cluster-driver` identity stays:
        // every person-owned cluster still uses it. Not-found is the steady state.
        let platform_accounts: Api<ServiceAccount> =
            Api::namespaced(ctx.client.clone(), &namespace);
        match platform_accounts
            .delete(
                &crate::spark::cluster_driver_for(group),
                &Default::default(),
            )
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        let platform_bindings: Api<RoleBinding> = Api::namespaced(ctx.client.clone(), &namespace);
        match platform_bindings
            .delete(
                &crate::spark::cluster_driver_for(group),
                &Default::default(),
            )
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
    }

    // The owner group changed: the identity the last reconcile applied is nobody's now, unless
    // another cluster of that group is live (#493, #1112).
    let current_driver = spec
        .owner
        .group
        .as_deref()
        .map(crate::spark::cluster_driver_for)
        .unwrap_or_else(|| crate::spark::CLUSTER_DRIVER.to_string());
    if let Some(stale) = previous.and_then(|status| status.driver_service_account.as_deref())
        && stale != current_driver
        && let Some(group) = stale.strip_prefix(&format!("{}-", crate::spark::CLUSTER_DRIVER))
        && !group.is_empty()
    {
        prune_driver_identity(&ctx.client, &clusters, &compute, &name, group).await?;
        prune_driver_identity(&ctx.client, &clusters, &namespace, &name, group).await?;
    }

    // The driver runs the group's own code, so the two admission policies that bound what it may
    // create go in before the SparkConnect exists (operator#773, operator#775). Each identity keeps
    // its own policy; these name the cluster driver alone.
    if let Err(e) = objects::apply_cluster(
        &ctx.client,
        &crate::spark::cluster_pod_guard_policy(),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster pod guard not applied");
        return Ok(action_after_failure(&e));
    }
    if let Err(e) = objects::apply_cluster(
        &ctx.client,
        &crate::spark::cluster_pod_guard_binding(&compute),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster pod guard not applied");
        return Ok(action_after_failure(&e));
    }
    if let Err(e) = objects::apply_cluster(
        &ctx.client,
        &crate::spark::cluster_config_map_guard_policy(),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster config map guard not applied");
        return Ok(action_after_failure(&e));
    }
    if let Err(e) = objects::apply_cluster(
        &ctx.client,
        &crate::spark::cluster_config_map_guard_binding(&compute),
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster config map guard not applied");
        return Ok(action_after_failure(&e));
    }

    // The server authenticates nobody: the policy that admits only the owner's pods, Nova
    // and Airflow goes in before the SparkConnect exists (internal#161 slice 4d). It lives in
    // the compute namespace with the server it guards; a cross-namespace owner reference is
    // rejected, so the `stardelt.io/spark-cluster` labels name the cluster instead (#3083).
    let policy = match crate::network_policy::spark_connect_ingress(&name, &namespace, &spec.owner)
    {
        Ok(mut policy) => {
            policy.metadata.namespace = Some(compute.clone());
            policy.metadata.labels = Some(labels(&name, &namespace));
            policy
        }
        Err(message) => {
            patch_status(
                &clusters,
                &name,
                status_value("Failed", None, None, None, Some(&message), generation),
            )
            .await?;
            tracing::info!(cluster = %name, %namespace, %message, "spark cluster cannot start");
            return Ok(Action::await_change());
        }
    };
    if let Err(e) = objects::apply::<NetworkPolicy>(&ctx.client, &compute, &policy, false).await {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster ingress policy not applied");
        return Ok(action_after_failure(&e));
    }

    let runtime = match Api::<ConfigMap>::namespaced(ctx.client.clone(), &namespace)
        .get(RUNTIME_CATALOGUE)
        .await
    {
        Ok(cm) => runtime_entry(&cm, &spec.runtime),
        Err(e) if is_not_found(&e) => Err(format!(
            "the runtime catalogue {RUNTIME_CATALOGUE} is missing"
        )),
        Err(e) => return Err(e),
    };
    let runtime = match runtime {
        Ok(entry) => entry,
        Err(message) => {
            patch_status(
                &clusters,
                &name,
                status_value("Failed", None, None, None, Some(&message), generation),
            )
            .await?;
            tracing::info!(cluster = %name, %namespace, %message, "spark cluster cannot start");
            return Ok(Action::await_change());
        }
    };

    let desired = match spark_connect(&name, &namespace, &compute, spec, &runtime) {
        Ok(object) => object,
        Err(message) => {
            patch_status(
                &clusters,
                &name,
                status_value("Failed", None, None, None, Some(&message), generation),
            )
            .await?;
            tracing::info!(cluster = %name, %namespace, %message, "spark cluster cannot start");
            return Ok(Action::await_change());
        }
    };

    if let Err(e) = objects::apply_dynamic(
        &ctx.client,
        &compute,
        &objects::spark_connect_resource(),
        &desired,
        false,
    )
    .await
    {
        patch_status(
            &clusters,
            &name,
            status_value("Failed", None, None, None, Some(&e.to_string()), generation),
        )
        .await?;
        tracing::info!(cluster = %name, %namespace, error = %e, "spark cluster SparkConnect not applied");
        return Ok(action_after_failure(&e));
    }

    // The group's own public front, one per cluster (#1826 slice 1): the group's VS Code kernel
    // reaches its own server at `spark-<cluster>.<base domain>` without the shared front.
    if let Some(group) = spec.owner.group.as_deref()
        && let Some(action) = apply_cluster_front(
            ctx.as_ref(),
            &clusters,
            &cluster,
            &name,
            &namespace,
            spec,
            group,
            generation,
        )
        .await?
    {
        return Ok(action);
    }

    let (state, _server_name, server_pod) = match connects.get(&format!("spc-{name}")).await {
        Ok(live) => (
            live.data
                .pointer("/status/state")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            live.data
                .pointer("/status/server/serviceName")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            live.data
                .pointer("/status/server/podName")
                .and_then(Value::as_str)
                .map(str::to_string),
        ),
        Err(e) if is_not_found(&e) => (None, None, None),
        Err(e) => return Err(e),
    };

    let pod = match server_pod.as_deref() {
        Some(pod_name) => {
            match Api::<Pod>::namespaced(ctx.client.clone(), &compute)
                .get(pod_name)
                .await
            {
                Ok(pod) => Some(pod),
                Err(e) if is_not_found(&e) => None,
                Err(e) => return Err(e),
            }
        }
        None => None,
    };
    let (phase, message) = phase_and_message(state.as_deref(), server_pod.as_deref(), pod.as_ref());

    let mut message = message;
    if phase == "Starting"
        && let (Some(pod), Some(server_pod_name)) = (pod.as_ref(), server_pod.as_deref())
        && let Some(code) = dead_driver(pod, k8s_openapi::jiff::Timestamp::now())
    {
        let (connect, sentence) = recreate_of(&name, server_pod_name, code);
        match connects.delete(&connect, &Default::default()).await {
            Err(e) if !is_not_found(&e) => return Err(e),
            _ => {}
        }
        message = Some(sentence);
    }

    let endpoint = (phase == "Running").then(|| endpoint_for(None, &name, &namespace));
    let started_at = if phase == "Running" {
        previous
            .and_then(|s| s.started_at.clone())
            .or_else(|| Some(k8s_openapi::jiff::Timestamp::now().to_string()))
    } else {
        None
    };

    let mut last_activity = previous.and_then(|s| s.last_activity_at.clone());
    let mut stop_for_idle = false;
    if phase == "Running" && spec.idle_stop_minutes > 0 {
        match executors_running(&ctx.client, &compute, server_pod.as_deref()).await {
            Ok(Some(active)) => {
                let decision = idle_decision(
                    last_activity.as_deref(),
                    active,
                    spec.idle_stop_minutes,
                    k8s_openapi::jiff::Timestamp::now(),
                );
                last_activity = decision.last_activity_at;
                stop_for_idle = decision.stop;
            }
            Ok(None) => {
                tracing::debug!(cluster = %name, %namespace, "idle check skipped: the driver pod is not observable")
            }
            Err(e) => {
                tracing::warn!(cluster = %name, %namespace, error = %e, "idle check failed; not stopping")
            }
        }
    }

    let next = status_with_identity(
        status_value(
            phase,
            endpoint.as_deref(),
            started_at.as_deref(),
            last_activity.as_deref(),
            message.as_deref(),
            generation,
        ),
        &driver_account,
    );
    // An unchanged status must not be patched (#274 rule 1): the 300 s requeue would otherwise
    // write the same status forever and the release gate would see a busy operator (#1340).
    if !crate::conditions::status_is_current(cluster.status.as_ref(), &next) {
        patch_status(&clusters, &name, next).await?;
    }

    if stop_for_idle {
        clusters
            .patch(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({ "spec": { "state": "Stopped" } })),
            )
            .await?;
        let now = k8s_openapi::jiff::Timestamp::now();
        let events: Api<Event> = Api::namespaced(ctx.client.clone(), &namespace);
        let event = Event {
            metadata: ObjectMeta {
                generate_name: Some(format!("{name}-idle-")),
                namespace: Some(namespace.clone()),
                ..Default::default()
            },
            involved_object: ObjectReference {
                api_version: Some("stardelt.io/v1alpha1".into()),
                kind: Some("SparkCluster".into()),
                name: Some(name.clone()),
                namespace: Some(namespace.clone()),
                uid: cluster.uid(),
                ..Default::default()
            },
            reason: Some("IdleStop".into()),
            message: Some(format!(
                "no job ran for {} minutes; the operator stopped the cluster",
                spec.idle_stop_minutes
            )),
            type_: Some("Normal".into()),
            source: Some(EventSource {
                component: Some("stardelt-operator".into()),
                host: None,
            }),
            first_timestamp: Some(Time(now)),
            last_timestamp: Some(Time(now)),
            count: Some(1),
            ..Default::default()
        };
        // The event is informative; a refused create must not fail the reconcile.
        if let Err(e) = events.create(&PostParams::default(), &event).await {
            tracing::warn!(cluster = %name, %namespace, error = %e, "idle-stop event not created");
        }
        tracing::info!(cluster = %name, %namespace, minutes = spec.idle_stop_minutes, "spark cluster stopped after idle");
        return Ok(Action::requeue(Duration::from_secs(10)));
    }

    tracing::info!(cluster = %name, %namespace, %phase, "reconciled");

    // The phase comes from the `SparkConnect`'s status, and the controller now watches that
    // object, so this is a resync, not a poll. `idle_stop_minutes` is 15 or more on every
    // shipped size (`preset`), so a 5-minute idle check still stops a cluster inside the minute
    // the object asks for.
    let requeue = if phase == "Starting" { 30 } else { 300 };
    Ok(Action::requeue(Duration::from_secs(requeue)))
}

pub(crate) fn error_policy(
    cluster: Arc<SparkCluster>,
    err: &kube::Error,
    ctx: Arc<Context>,
) -> Action {
    crate::controller::error_policy(cluster, err, ctx)
}

#[cfg(test)]
#[path = "spark_cluster_tests.rs"]
mod tests;
