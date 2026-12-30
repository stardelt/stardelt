//! A `StreamApp` (D42): the SparkApplication that runs it and the ConfigMap that carries the
//! job. Pure builders plus the reconciler that applies them.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::{ConfigMap, Pod, Secret};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::api::{
    DeleteParams, DynamicObject, ListParams, ObjectMeta, Patch, PatchParams, TypeMeta,
};
use kube::runtime::controller::Action;
use kube::runtime::reflector::ObjectRef;
use kube::{Api, ResourceExt};
use serde_json::json;
use sha2::{Digest, Sha256};

use crate::controller::Context;
use crate::crd::{
    Condition, Connection, DeletionPolicy, SinkMode, StreamApp, StreamAppSpec, StreamAppStatus,
    StreamRestartPolicy,
};
use crate::objects::{self, FIELD_MANAGER};
use crate::spark;

pub const JOB_FILE: &str = "stream.py";
pub const JOB_MOUNT: &str = "/opt/job";

/// The bus the streaming pillar installs (`kafka.rs`: `Kafka` `kafka`, plain listener 9092).
pub fn internal_bootstrap(namespace: &str) -> String {
    format!("kafka-kafka-bootstrap.{namespace}.svc.cluster.local:9092")
}

fn labels() -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "app.kubernetes.io/managed-by".to_string(),
            FIELD_MANAGER.to_string(),
        ),
        ("stardelt.io/component".to_string(), "stream".to_string()),
    ])
}

/// The labels the Spark operator copies from `spec.driver`/`spec.executor` onto the
/// pods it submits. The pod mapper (`stream_of_pod`) reads them first: the pods live
/// in the compute namespace, so their own namespace cannot name the `StreamApp`
/// (review on stardelt/stardelt#3471). Built as a value (not inline `json!` keys,
/// which would stringify the constant names) so the label names stay defined once
/// in `spark.rs`.
fn stream_pod_labels(app: &str, platform: &str) -> serde_json::Value {
    serde_json::Value::Object(
        [
            (
                crate::spark::STREAM_APP_LABEL.to_string(),
                serde_json::Value::String(app.to_string()),
            ),
            (
                crate::spark::STREAM_APP_NAMESPACE_LABEL.to_string(),
                serde_json::Value::String(platform.to_string()),
            ),
        ]
        .into_iter()
        .collect(),
    )
}

/// The first twelve hex characters of sha256 over the job script this binary embeds. It is
/// written as an annotation on the `SparkApplication` so an operator upgrade that changes
/// `stream_job.py` is visible on the live object, and the reconciler can resubmit an
/// application that an older binary submitted instead of leaving it on the old code.
pub fn job_script_hash() -> String {
    let mut hasher = Sha256::new();
    hasher.update(include_str!("stream_job.py").as_bytes());
    hasher
        .finalize()
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// True when the live `SparkApplication` was written by a binary whose job script differs
/// from this one: an application without the annotation predates the annotation itself.
/// Only an application this operator created is considered; anything else is left alone.
fn job_script_changed(app: &DynamicObject) -> bool {
    let ours = app
        .metadata
        .labels
        .as_ref()
        .and_then(|l| l.get("app.kubernetes.io/managed-by"))
        .map(String::as_str)
        == Some(FIELD_MANAGER);
    if !ours {
        return false;
    }
    let running = app
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get(JOB_SCRIPT_ANNOTATION))
        .map(String::as_str);
    running != Some(job_script_hash().as_str())
}

pub fn job_config_map(namespace: &str, app: &str) -> ConfigMap {
    ConfigMap {
        metadata: ObjectMeta {
            name: Some(format!("{app}-job")),
            namespace: Some(namespace.to_string()),
            labels: Some(labels()),
            ..Default::default()
        },
        data: Some(BTreeMap::from([(
            JOB_FILE.to_string(),
            include_str!("stream_job.py").to_string(),
        )])),
        ..Default::default()
    }
}
pub fn checkpoint_for(spec: &StreamAppSpec, namespace: &str, app: &str) -> String {
    match spec.sink.checkpoint_prefix.as_deref() {
        Some(prefix) => format!("s3a://lakehouse/{prefix}"),
        None => format!("s3a://lakehouse/checkpoints/{namespace}/{app}"),
    }
}

fn resolve_run_as(spec: &StreamAppSpec) -> Result<String, String> {
    if let Some(run_as) = spec.run_as.as_deref() {
        return Ok(run_as.to_string());
    }
    if let Some(group) = spec.owner_group.as_deref() {
        return Ok(format!("pipeline-{group}"));
    }
    Err("runAs is required (or set ownerGroup to derive pipeline-<group>)".to_string())
}

/// A Kubernetes object name for the `KafkaTopic`. The topic itself may contain
/// characters a DNS-1123 subdomain does not allow (`_`, upper case) or may be
/// owned by another `KafkaTopic`, so the topic name lives in `spec.topicName`.
fn topic_resource_name(app: &str, topic: &str) -> String {
    let legal = !topic.is_empty()
        && topic.len() <= 63
        && topic
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '.')
        && topic.starts_with(|c: char| c.is_ascii_alphanumeric())
        && topic.ends_with(|c: char| c.is_ascii_alphanumeric());
    if legal {
        topic.to_string()
    } else {
        format!("stream-{app}")
    }
}

/// The `KafkaTopic` for a stream's source topic on the platform's own bus. The owner
/// reference is written only for `DeletionPolicy::Delete`: a retained topic must outlive its
/// `StreamApp`, so the garbage collector must not own it (D18).
pub fn kafka_topic(
    app: &str,
    topic: &str,
    owner: &OwnerReference,
    deletion_policy: DeletionPolicy,
) -> DynamicObject {
    let mut topic_labels = labels();
    topic_labels.insert("strimzi.io/cluster".to_string(), "kafka".to_string());
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "kafka.strimzi.io/v1".into(),
            kind: "KafkaTopic".into(),
        }),
        metadata: ObjectMeta {
            name: Some(topic_resource_name(app, topic)),
            labels: Some(topic_labels),
            // D18: a retained topic must outlive its StreamApp, so the garbage collector must
            // not own it. `Delete` keeps the owner reference the operator always wrote.
            owner_references: (deletion_policy == DeletionPolicy::Delete)
                .then(|| vec![owner.clone()]),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "topicName": topic,
                "partitions": 1,
                "replicas": 1,
                "config": {
                    "retention.ms": "604800000"
                }
            }
        }),
    }
}

/// The name of an existing `KafkaTopic` that already manages `topic`, if any.
/// The topic name is `spec.topicName` when set (Strimzi), otherwise the object name.
pub fn topic_owner(existing: &[DynamicObject], topic: &str) -> Option<String> {
    existing.iter().find_map(|t| {
        let effective = t
            .data
            .pointer("/spec/topicName")
            .and_then(|v| v.as_str())
            .unwrap_or_else(|| t.metadata.name.as_deref().unwrap_or(""));
        (effective == topic).then(|| t.name_any())
    })
}

/// Whether an existing `KafkaTopic` already satisfies `desired`: it manages the same
/// topic and its `spec` is what the operator would apply. The object's name may differ
/// (the demo applies `pegelonline-continuous` for the topic `pegelonline.continuous`),
/// and the operator writes nothing in either case. A spec that differs is a real
/// conflict and must stay a warning (`#320`).
pub fn topic_satisfied(existing: &[DynamicObject], topic: &str, desired: &DynamicObject) -> bool {
    existing.iter().any(|t| {
        let effective = t
            .data
            .pointer("/spec/topicName")
            .and_then(|v| v.as_str())
            .unwrap_or_else(|| t.metadata.name.as_deref().unwrap_or(""));
        effective == topic && t.data.get("spec") == desired.data.get("spec")
    })
}

/// The request is a quarter core so four streams fit on the 8-CPU dev node and a release gate's
/// Spark executor still finds a free core; the CPU limit stays a full core (`coreLimit` on the
/// driver, `cores` on the executor), so a stream bursts when it needs to.
pub fn spark_application(
    compute: &str,
    platform: &str,
    app: &str,
    spec: &StreamAppSpec,
    bootstrap: &str,
    checkpoint: &str,
    token_endpoint: &str,
) -> Result<DynamicObject, String> {
    let run_as = resolve_run_as(spec)?;
    let sp = format!("sp-{run_as}");
    let restart = match spec.restart_policy {
        StreamRestartPolicy::Always => "Always",
        StreamRestartPolicy::OnFailure => "OnFailure",
    };
    let merge_keys = spec.sink.merge_keys.join(",");
    let catalog_uri = format!("http://lakekeeper.{platform}.svc.cluster.local:8181/catalog");
    let mode = match spec.sink.mode {
        SinkMode::Merge => "merge",
        SinkMode::Append => "append",
    };
    let c = &spec.sink.catalog;
    let s3_secret = crate::prerequisites::S3_SECRET;
    let mut spark_conf = json!({
        // The image carries both jars already (`iceberg-spark-runtime.jar` and the Kafka
        // connector, platform#601). `spark.jars.packages` would resolve them from Maven
        // Central at submit time — against the "pinned artifacts, not Maven at pod start"
        // rule — and the published coordinates are Scala 2.12/3.5, while the image is
        // Spark 4.1.4/Scala 2.13, so the fetched jars could not link.
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.hadoop.fs.s3a.endpoint": crate::prerequisites::s3_endpoint(platform),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
    });
    spark_conf[format!("spark.sql.catalog.{c}.s3.endpoint")] =
        json!(crate::prerequisites::s3_endpoint(platform));
    spark_conf[format!("spark.sql.catalog.{c}.s3.path-style-access")] = json!("true");
    // The executor reads and writes Iceberg data files, so it needs the same S3 credentials
    // as the driver. The Spark operator maps `spark.kubernetes.executor.secretKeyRef.*` to
    // executor environment variables (the shape Spark Connect already uses).
    spark_conf["spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID"] =
        json!(format!("{s3_secret}:access-key"));
    spark_conf["spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY"] =
        json!(format!("{s3_secret}:secret-key"));
    spark_conf["spark.kubernetes.executor.secretKeyRef.AWS_REGION"] =
        json!(format!("{s3_secret}:region"));
    // The executor may refresh the catalog token (OAuth2Util.AuthSession), so it needs the
    // same catalog identity as the driver (#341). Client id/secret come from the principal
    // Secret; the token URL is not secret-backed (the driver passes it as a literal value),
    // so it is injected as a plain executor env var rather than a secretKeyRef.
    spark_conf["spark.kubernetes.executor.secretKeyRef.CATALOG_CLIENT_ID"] =
        json!(format!("{sp}:client-id"));
    spark_conf["spark.kubernetes.executor.secretKeyRef.CATALOG_CLIENT_SECRET"] =
        json!(format!("{sp}:client-secret"));
    spark_conf["spark.executorEnv.CATALOG_TOKEN_URL"] = json!(token_endpoint);

    Ok(DynamicObject {
        types: Some(TypeMeta {
            api_version: "sparkoperator.k8s.io/v1beta2".into(),
            kind: "SparkApplication".into(),
        }),
        metadata: ObjectMeta {
            name: Some(app.to_string()),
            namespace: Some(compute.to_string()),
            labels: Some({
                let mut workload = labels();
                // The controller maps this application back to its `StreamApp`
                // through these labels (#3084): no owner reference can link them.
                workload.insert(spark::STREAM_APP_LABEL.to_string(), app.to_string());
                workload.insert(
                    spark::STREAM_APP_NAMESPACE_LABEL.to_string(),
                    platform.to_string(),
                );
                workload
            }),
            annotations: Some(BTreeMap::from([(
                JOB_SCRIPT_ANNOTATION.to_string(),
                job_script_hash(),
            )])),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "type": "Python",
                "pythonVersion": "3",
                "mode": "cluster",
                "image": spark::image(),
                "imagePullPolicy": "IfNotPresent",
                "sparkVersion": "4.1.4",
                "mainApplicationFile": "local:///opt/job/stream.py",
                "arguments": [
                    "--bootstrap-servers", bootstrap,
                    "--topic", spec.source.topic,
                    "--catalog", spec.sink.catalog,
                    "--catalog-uri", catalog_uri,
                    "--table", spec.sink.table,
                    "--mode", mode,
                    "--merge-keys", merge_keys,
                    "--checkpoint", checkpoint,
                ],
                "restartPolicy": restart_policy(restart),
                "sparkConf": spark_conf,
                "driver": {
                    "cores": 1,
                    "coreRequest": "250m",
                    "coreLimit": "1200m",
                    "memory": "2g",
                    "memoryOverhead": "1g",
                    // The pod mapper (`stream_of_pod`) reads these first: the pods live
                    // in the compute namespace, so their own namespace cannot name the
                    // `StreamApp`. The Spark operator copies `spec.driver.labels` onto
                    // the driver pod (review on #3471).
                    "labels": stream_pod_labels(app, platform),
                    // The platform-authored stream identity (platform#1210 option B): its executors may
                    // read the stream's own sp-pipeline-<group> catalog Secret, which the shared Connect
                    // driver must never be able to hand to user code.
                    "serviceAccount": spark::STREAM_DRIVER,
                    // Pod Security `restricted` (platform#1096 question 5). The image's own uid
                    // is 185, so this declares what already happens; the four fields are what an
                    // enforcing namespace checks.
                    "podSecurityContext": {
                        "runAsNonRoot": true,
                        "runAsUser": 185,
                        "fsGroup": 185,
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "securityContext": {
                        "allowPrivilegeEscalation": false,
                        "capabilities": {"drop": ["ALL"]},
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "env": [
                        {"name": "CATALOG_CLIENT_ID", "valueFrom": {"secretKeyRef": {"name": sp, "key": "client-id"}}},
                        {"name": "CATALOG_CLIENT_SECRET", "valueFrom": {"secretKeyRef": {"name": sp, "key": "client-secret"}}},
                        {"name": "CATALOG_TOKEN_URL", "value": token_endpoint},
                        {"name": "AWS_ACCESS_KEY_ID", "valueFrom": {"secretKeyRef": {"name": s3_secret, "key": "access-key"}}},
                        {"name": "AWS_SECRET_ACCESS_KEY", "valueFrom": {"secretKeyRef": {"name": s3_secret, "key": "secret-key"}}},
                        {"name": "AWS_REGION", "valueFrom": {"secretKeyRef": {"name": s3_secret, "key": "region"}}}
                    ],
                    "volumeMounts": [{"name": "job", "mountPath": JOB_MOUNT}],
                },
                "executor": {
                    "cores": 1,
                    "coreRequest": "250m",
                    "instances": 1,
                    // The admission policy `spark-stream-executor-pods` (platform#1096
                    // question 2) admits only executor pods that run as the token-less
                    // `spark-executor` ServiceAccount. Without this line Spark submits the
                    // executor as `default` and the policy refuses every pod: the stream runs
                    // with no executor at all (measured on `pegelonline`, 2026-11-13T10:0xZ).
                    "serviceAccount": spark::EXECUTOR,
                    // Same propagated labels as the driver: executors fall back to
                    // `app-name` + their own (compute) namespace without them.
                    "labels": stream_pod_labels(app, platform),
                    // Pod Security `restricted` (platform#1096 question 5); same image, same uid.
                    "podSecurityContext": {
                        "runAsNonRoot": true,
                        "runAsUser": 185,
                        "fsGroup": 185,
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "securityContext": {
                        "allowPrivilegeEscalation": false,
                        "capabilities": {"drop": ["ALL"]},
                        "seccompProfile": {"type": "RuntimeDefault"},
                    },
                    "memory": "2g",
                    "memoryOverhead": "1g",
                    "volumeMounts": [{"name": "job", "mountPath": JOB_MOUNT}],
                },
                "volumes": [{"name": "job", "configMap": {"name": format!("{app}-job")}}],
            }
        }),
    })
}

/// Copy a Secret from the platform namespace into the compute namespace so a driver
/// there can read it (stardelt/stardelt#3084). The copy keeps the same name,
/// type and data, and carries our labels plus `stardelt.io/mirrored-from: <platform>`.
/// Only the name is ever logged: a Secret value in a log is a leak.
pub async fn mirror_secret(
    client: &kube::Client,
    platform_ns: &str,
    compute_ns: &str,
    name: &str,
) -> Result<(), kube::Error> {
    let source: Api<Secret> = Api::namespaced(client.clone(), platform_ns);
    let existing = source.get(name).await?;
    let mut mirrored_labels = labels();
    mirrored_labels.insert(
        "stardelt.io/mirrored-from".to_string(),
        platform_ns.to_string(),
    );
    let mirror = Secret {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(compute_ns.to_string()),
            labels: Some(mirrored_labels),
            ..Default::default()
        },
        type_: existing.type_.clone(),
        data: existing.data.clone(),
        ..Default::default()
    };
    objects::apply(client, compute_ns, &mirror, false).await?;
    tracing::info!(secret = %name, platform = %platform_ns, compute = %compute_ns, "stream secret mirrored");
    Ok(())
}

/// The compute objects carry no owner reference (a namespaced owner in another namespace
/// is rejected), so this finalizer keeps the `StreamApp` readable until they are deleted,
/// mirroring `spark_cluster.rs` (stardelt/stardelt#3083 slice 5).
const STREAMAPP_FINALIZER: &str = "stardelt.io/stream-app";

async fn patch_streamapp_finalizers(
    apps: &Api<StreamApp>,
    app: &StreamApp,
    finalizers: Vec<String>,
) -> Result<(), kube::Error> {
    apps.patch(
        &app.name_any(),
        &PatchParams::default(),
        &Patch::Merge(json!({ "metadata": { "finalizers": finalizers } })),
    )
    .await?;
    Ok(())
}

async fn ensure_streamapp_finalizer(
    apps: &Api<StreamApp>,
    app: &StreamApp,
) -> Result<(), kube::Error> {
    if app.finalizers().iter().any(|f| f == STREAMAPP_FINALIZER) {
        return Ok(());
    }
    let mut finalizers = app.finalizers().to_vec();
    finalizers.push(STREAMAPP_FINALIZER.to_string());
    patch_streamapp_finalizers(apps, app, finalizers).await
}

async fn remove_streamapp_finalizer(
    apps: &Api<StreamApp>,
    app: &StreamApp,
) -> Result<(), kube::Error> {
    if !app.finalizers().iter().any(|f| f == STREAMAPP_FINALIZER) {
        return Ok(());
    }
    let finalizers: Vec<String> = app
        .finalizers()
        .iter()
        .filter(|f| *f != STREAMAPP_FINALIZER)
        .cloned()
        .collect();
    patch_streamapp_finalizers(apps, app, finalizers).await
}

fn owner_reference(app: &StreamApp) -> OwnerReference {
    OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "StreamApp".into(),
        name: app.name_any(),
        uid: app.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

fn now_rfc3339() -> String {
    k8s_openapi::jiff::Timestamp::now().to_string()
}

/// How long a just-(re)submitted application counts as `Restarting`. Spark resubmits a
/// failed streaming app within seconds; a submission that has run this long is healthy
/// again even though its cumulative `executionAttempts` stays > 1 (operator#322, this ticket).
const RESTART_WINDOW_SECS: i64 = 600;
/// A `PENDING_RERUN` SparkApplication with no pod is only resubmitted after this many
/// seconds, so a normal restart (the Spark operator recreates the driver) is not cut short.
const PENDING_RERUN_GRACE_SECS: i64 = 120;
/// Never resubmit more than this many times without the counter being reset by a run.
const PENDING_RERUN_MAX_RECOVERIES: i64 = 3;
const PENDING_RERUN_ANNOTATION: &str = "stardelt.io/pending-rerun-recoveries";
/// The job script a `SparkApplication` was submitted with (`job_script_hash`). The spec does
/// not change when `stream_job.py` does, so this annotation is what tells a running stream
/// apart from one an older operator submitted.
const JOB_SCRIPT_ANNOTATION: &str = "stardelt.io/job-script";

/// The `phase` and `Ready` reason for a `SparkApplication` status.
pub fn stream_state(
    state: Option<&str>,
    execution_attempts: i64,
    last_submission: Option<&str>,
    now: k8s_openapi::jiff::Timestamp,
) -> (&'static str, &'static str) {
    match state {
        Some("RUNNING") | Some("SUBMITTED") => {
            let fresh = last_submission
                .and_then(|s| s.parse::<k8s_openapi::jiff::Timestamp>().ok())
                .map(|t| {
                    let age = now.as_second() - t.as_second();
                    (0..RESTART_WINDOW_SECS).contains(&age)
                })
                .unwrap_or(false);
            if execution_attempts > 1 && fresh {
                ("Running", "Restarting")
            } else {
                ("Running", "Running")
            }
        }
        Some("COMPLETED") => ("Stopped", "Stopped"),
        Some("FAILED") | Some("SUBMISSION_FAILED") => ("Failed", "Failed"),
        _ => ("Pending", "Pending"),
    }
}

/// Whether a `PENDING_RERUN` application is wedged: no pod of any kind is left and the
/// object is older than the grace period. A missing creation timestamp is *not* wedged.
pub fn pending_rerun_is_wedged(
    state: Option<&str>,
    pod_count: usize,
    created: Option<i64>,
    now: i64,
) -> bool {
    state == Some("PENDING_RERUN")
        && pod_count == 0
        && created.is_some_and(|c| now - c > PENDING_RERUN_GRACE_SECS)
}

/// Whether a recovery must wait before the SparkApplication is re-applied: the app was
/// deleted (a recovery) and a pod of the previous submission still exists. Re-applying
/// now makes spark-submit create a driver pod with two controller ownerReferences
/// (the old app's UID and the new one), which the API server refuses with 422.
pub fn recovery_must_wait(app_missing: bool, old_pods: usize) -> bool {
    app_missing && old_pods > 0
}

/// The `StreamApp` a compute-namespace `SparkApplication` belongs to. The application
/// carries [`STREAM_APP_LABEL`] and [`STREAM_APP_NAMESPACE_LABEL`]
/// (`spark_application`), and the controller maps it back through them
/// (stardelt/stardelt#3084), because a cross-namespace owner reference is rejected. A
/// label-less application returns `None`: pre-move platform copies carry no mapping
/// labels and never match the controller's label-selected watch, so the upgrade path
/// deletes them by direct lookup on the next reconcile instead (300 s requeue).
pub(crate) fn stream_of_spark_application(obj: &DynamicObject) -> Option<ObjectRef<StreamApp>> {
    let name = obj
        .metadata
        .labels
        .as_ref()?
        .get(crate::spark::STREAM_APP_LABEL)?
        .clone();
    let namespace = obj
        .metadata
        .labels
        .as_ref()
        .and_then(|labels| {
            labels
                .get(crate::spark::STREAM_APP_NAMESPACE_LABEL)
                .cloned()
        })
        .or_else(|| obj.metadata.namespace.clone())?;
    Some(ObjectRef::new(&name).within(&namespace))
}

/// The `StreamApp` a Spark pod belongs to. The Spark operator labels every driver and executor
/// pod with its application name (`sparkoperator.k8s.io/app-name`), and the application is
/// named after the `StreamApp` (`spark_application(&compute, &platform, &name, …)`), so the label value
/// is the object's name. The compute-namespace pods also carry the propagated
/// [`STREAM_APP_LABEL`] and [`STREAM_APP_NAMESPACE_LABEL`], which name the platform
/// namespace the pod's own namespace cannot (stardelt/stardelt#3084).
pub(crate) fn stream_of_pod(pod: &Pod) -> Option<ObjectRef<StreamApp>> {
    let labels = pod.metadata.labels.as_ref()?;
    if let (Some(name), Some(namespace)) = (
        labels.get(crate::spark::STREAM_APP_LABEL),
        labels.get(crate::spark::STREAM_APP_NAMESPACE_LABEL),
    ) {
        return Some(ObjectRef::new(name).within(namespace));
    }
    let app = pod.labels().get("sparkoperator.k8s.io/app-name")?;
    Some(ObjectRef::new(app).within(pod.namespace().as_deref()?))
}

/// The scheduler's sentence for a pod it cannot place, or `None` when the pod is
/// schedulable or has already run. A driver can be `RUNNING` while every executor waits
/// like this (for example "0/1 nodes are available: 1 Insufficient cpu"), and Spark
/// reports the application as healthy — so the stream must say it is not doing work.
pub fn unschedulable_message(pod: &Pod) -> Option<String> {
    let status = pod.status.as_ref()?;
    if status.phase.as_deref() != Some("Pending") {
        return None;
    }
    let conditions = status.conditions.as_deref()?;
    conditions.iter().find_map(|c| {
        (c.type_ == "PodScheduled" && c.status == "False").then(|| {
            c.message
                .clone()
                .unwrap_or_else(|| "the executor is not schedulable".to_string())
        })
    })
}

/// The v2 controller refuses to retry when the interval fields are absent (`invalid retry
/// interval`), even when `type` is set, so both failure paths carry explicit values.
fn restart_policy(restart: &str) -> serde_json::Value {
    json!({
        "type": restart,
        "onFailureRetries": 3,
        "onFailureRetryInterval": 10,
        "onSubmissionFailureRetries": 3,
        "onSubmissionFailureRetryInterval": 10,
    })
}

fn ready_condition(
    phase: &str,
    reason: &str,
    generation: Option<i64>,
    previous: Option<&Condition>,
    now: &str,
) -> Condition {
    let status = if phase == "Running" && reason != "ExecutorsUnschedulable" {
        "True"
    } else {
        "False"
    };
    crate::conditions::set_condition(
        previous.map(std::slice::from_ref).unwrap_or(&[]),
        "Ready",
        status,
        reason,
        None,
        generation,
        now,
    )
}

/// The `status` half of the merge patch. `lastError` is serialized as an explicit JSON `null`
/// when it is absent: the `StreamAppStatus` struct skips `None`, and a merge patch that omits a
/// key leaves the previous value in place (operator#362).
fn status_patch(
    phase: &str,
    reason: &str,
    generation: Option<i64>,
    previous: Option<&Condition>,
    last_error: Option<String>,
    attempts: Option<i64>,
    last_submitted_at: Option<String>,
) -> serde_json::Value {
    let now = now_rfc3339();
    let status = StreamAppStatus {
        phase: phase.into(),
        last_error: last_error.clone(),
        attempts,
        last_submitted_at,
        conditions: vec![ready_condition(phase, reason, generation, previous, &now)],
        observed_generation: generation,
    };
    let mut value = serde_json::to_value(status).unwrap_or_else(|_| json!({}));
    if last_error.is_none() {
        value["lastError"] = serde_json::Value::Null;
    }
    value
}

#[allow(clippy::too_many_arguments)]
async fn patch_stream_status(
    apps: &Api<StreamApp>,
    name: &str,
    current: Option<&StreamAppStatus>,
    generation: Option<i64>,
    previous: Option<&Condition>,
    phase: &str,
    reason: &str,
    last_error: Option<String>,
    attempts: Option<i64>,
    last_submitted_at: Option<String>,
) -> Result<(), kube::Error> {
    let status = status_patch(
        phase,
        reason,
        generation,
        previous,
        last_error,
        attempts,
        last_submitted_at,
    );
    if crate::conditions::status_is_current(current, &status) {
        return Ok(());
    }
    apps.patch_status(
        name,
        &PatchParams::default(),
        &Patch::Merge(json!({ "status": status })),
    )
    .await?;
    crate::metrics::record_status_write("stream_app");
    Ok(())
}

fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(r) if r.code == 404)
}

pub async fn reconcile_stream_app(
    app: Arc<StreamApp>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    if app.metadata.deletion_timestamp.is_some() {
        // The compute objects carry no owner reference (a namespaced owner in another
        // namespace is rejected), so the finalizer removes them by name here
        // (stardelt/stardelt#3084, as in slice 5). Not-found is the steady state.
        let name = app.name_any();
        let namespace = app.namespace().unwrap_or_else(|| "default".into());
        let compute = crate::spark::compute_namespace(&namespace);
        let apps: Api<StreamApp> = Api::namespaced(ctx.client.clone(), &namespace);
        let spark_api: Api<DynamicObject> = Api::namespaced_with(
            ctx.client.clone(),
            &compute,
            &objects::spark_application_resource(),
        );
        match spark_api.delete(&name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        let config_maps: Api<ConfigMap> = Api::namespaced(ctx.client.clone(), &compute);
        match config_maps
            .delete(&format!("{name}-job"), &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), &compute);
        let mut mirror_names = vec![crate::prerequisites::S3_SECRET.to_string()];
        if let Ok(run_as) = resolve_run_as(&app.spec) {
            mirror_names.push(format!("sp-{run_as}"));
        }
        // The ticket declares this benign: every reconcile re-applies the mirrors
        // (step 5) before the application, so a remaining stream recreates what it
        // needs on its next reconcile (stardelt/stardelt#3084).
        for secret_name in mirror_names {
            match secrets.delete(&secret_name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
        }
        remove_streamapp_finalizer(&apps, &app).await?;
        return Ok(Action::await_change());
    }
    let name = app.name_any();
    let namespace = app.namespace().unwrap_or_else(|| "default".into());
    let compute = crate::spark::compute_namespace(&namespace);
    let apps: Api<StreamApp> = Api::namespaced(ctx.client.clone(), &namespace);
    ensure_streamapp_finalizer(&apps, &app).await?;
    let previous = app
        .status
        .as_ref()
        .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
    let generation = app.metadata.generation;

    if app.spec.stopped {
        let spark_api: Api<DynamicObject> = Api::namespaced_with(
            ctx.client.clone(),
            &compute,
            &objects::spark_application_resource(),
        );
        match spark_api.delete(&name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        patch_stream_status(
            &apps,
            &name,
            app.status.as_ref(),
            generation,
            previous,
            "Stopped",
            "Stopped",
            None,
            None,
            None,
        )
        .await?;
        tracing::info!(stream = %name, %namespace, "stream stopped");
        return Ok(Action::requeue(Duration::from_secs(300)));
    }

    // Upgrade from 0.0.6: a `SparkApplication <name>` carrying our managed-by label may
    // still live in the platform namespace (stardelt/stardelt#3084, mirroring the
    // slice-5 move). Delete it there and the `<name>-job` ConfigMap too (its owner
    // reference points at the live `StreamApp`, so the garbage collector will not remove
    // it), then requeue with no status patch; the next reconcile applies the compute
    // objects and the status follows the normal path.
    let platform_spark_api: Api<DynamicObject> = Api::namespaced_with(
        ctx.client.clone(),
        &namespace,
        &objects::spark_application_resource(),
    );
    if let Some(old) = platform_spark_api.get_opt(&name).await?
        && old
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("app.kubernetes.io/managed-by"))
            .map(String::as_str)
            == Some(FIELD_MANAGER)
    {
        tracing::info!(stream = %name, %namespace, compute = %compute, "stream moving to the compute namespace");
        match platform_spark_api
            .delete(&name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        let platform_config_maps: Api<ConfigMap> = Api::namespaced(ctx.client.clone(), &namespace);
        match platform_config_maps
            .delete(&format!("{name}-job"), &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
        return Ok(Action::requeue(Duration::from_secs(10)));
    }

    let (bootstrap, create_topic) = match app.spec.source.connection_ref.as_deref() {
        Some(conn_name) => {
            let conn = Api::<Connection>::namespaced(ctx.client.clone(), &namespace)
                .get(conn_name)
                .await;
            let bootstrap = match conn {
                Ok(c) => c.spec.config.get("bootstrapServers").cloned(),
                Err(e) if is_not_found(&e) => None,
                Err(e) => return Err(e),
            };
            match bootstrap {
                Some(b) => (b, false),
                None => {
                    let msg =
                        format!("source Connection {conn_name} has no config.bootstrapServers");
                    patch_stream_status(
                        &apps,
                        &name,
                        app.status.as_ref(),
                        generation,
                        previous,
                        "Failed",
                        "Failed",
                        Some(msg),
                        None,
                        None,
                    )
                    .await?;
                    return Ok(Action::requeue(Duration::from_secs(60)));
                }
            }
        }
        None => (internal_bootstrap(&namespace), true),
    };

    let owner = owner_reference(&app);
    let checkpoint = checkpoint_for(&app.spec, &namespace, &name);
    if create_topic {
        let topic = kafka_topic(
            &name,
            &app.spec.source.topic,
            &owner,
            app.spec.deletion_policy,
        );
        let topics: Api<DynamicObject> = Api::namespaced_with(
            ctx.client.clone(),
            &namespace,
            &objects::kafka_topic_resource(),
        );
        let existing = topics.list(&Default::default()).await?.items;
        let own = topic.name_any();
        match topic_owner(&existing, &app.spec.source.topic) {
            Some(other) if other != own => {
                if topic_satisfied(&existing, &app.spec.source.topic, &topic) {
                    // Nothing to apply: the topic exists with the spec we want. Debug, not
                    // warn — the reconcile runs every 60 s on a healthy stream (#320).
                    tracing::debug!(
                        stream = %name, %namespace, topic = %app.spec.source.topic, owner = %other,
                        "topic is already managed by an identical KafkaTopic; nothing to apply"
                    );
                } else {
                    tracing::warn!(
                        stream = %name, %namespace, topic = %app.spec.source.topic, owner = %other,
                        "topic is already managed by another KafkaTopic with a different spec; not applying ours"
                    );
                }
            }
            _ => {
                objects::apply_dynamic(
                    &ctx.client,
                    &namespace,
                    &objects::kafka_topic_resource(),
                    &topic,
                    false,
                )
                .await?;
            }
        }
    }
    let cm = job_config_map(&compute, &name);
    objects::apply(&ctx.client, &compute, &cm, false).await?;
    let spark_api: Api<DynamicObject> = Api::namespaced_with(
        ctx.client.clone(),
        &compute,
        &objects::spark_application_resource(),
    );
    if let Some(existing) = spark_api.get_opt(&name).await? {
        // The job script lives in a ConfigMap, so a new `stream_job.py` does not change the
        // SparkApplication's spec: a stream submitted by an older binary keeps running the
        // old code until it happens to fail. A fix that reaches the operator and not the
        // running stream is not live (operator#372/#373 fixed the dedupe while the two live
        // streams still ran the previous script). Delete and let the next reconcile apply
        // the current one; the `old_pods` wait below then lets the previous driver end first.
        if job_script_changed(&existing) {
            tracing::info!(
                stream = %name, %namespace, script = %job_script_hash(),
                "the running application carries a different job script; resubmitting it"
            );
            match spark_api.delete(&name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Err(e),
            }
            // The delete and the pod's termination are watched now (#274 rule 4), so 30 s is the
            // fallback for a missed event, not the wait.
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
    } else {
        let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &compute);
        let selector = format!("sparkoperator.k8s.io/app-name={name}");
        let old_pods = pods
            .list(&ListParams::default().labels(&selector))
            .await?
            .items
            .len();
        // The label list can miss a driver pod that is terminating (its labels are already
        // gone or the cache is behind) or one the Spark operator recreated for the deleted
        // application: `spark-submit` then collides on the pod name and the stream flashes
        // `Failed` with "driver pod already exist" (operator#378). A pod fetched by name
        // still exists while it carries a `deletionTimestamp`.
        let driver = pods.get_opt(&format!("{name}-driver")).await?;
        // Upgrade from 0.0.6: the platform-namespace driver may still be terminating
        // after the move delete above. Applying the compute application while it runs
        // puts two writers on one checkpoint, so wait for the platform pods too
        // (review on #3471).
        let platform_pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &namespace);
        let platform_old_pods = platform_pods
            .list(&ListParams::default().labels(&selector))
            .await?
            .items
            .len();
        let platform_driver = platform_pods.get_opt(&format!("{name}-driver")).await?;
        if recovery_must_wait(true, old_pods)
            || driver.is_some()
            || recovery_must_wait(true, platform_old_pods)
            || platform_driver.is_some()
        {
            // The same fallback: the pod watch wakes the reconcile when the old pod goes away.
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
    }
    mirror_secret(
        &ctx.client,
        &namespace,
        &compute,
        crate::prerequisites::S3_SECRET,
    )
    .await?;
    if let Ok(run_as) = resolve_run_as(&app.spec) {
        mirror_secret(&ctx.client, &namespace, &compute, &format!("sp-{run_as}")).await?;
    }
    let identity = ctx
        .identity
        .get(&ObjectRef::new(crate::identity::CONFIGMAP_NAME).within(&namespace));
    let token_endpoint = crate::maintenance::token_endpoint(identity.as_deref());
    let spark = spark_application(
        &compute,
        &namespace,
        &name,
        &app.spec,
        &bootstrap,
        &checkpoint,
        &token_endpoint,
    )
    .map_err(|e| kube::Error::Service(Box::new(std::io::Error::other(e))))?;
    objects::apply_dynamic(
        &ctx.client,
        &compute,
        &objects::spark_application_resource(),
        &spark,
        false,
    )
    .await?;

    let (phase, reason, last_error, attempts, last_submitted_at) = match spark_api.get(&name).await
    {
        Ok(obj) => {
            let state = obj
                .data
                .get("status")
                .and_then(|s| s.get("applicationState"))
                .and_then(|a| a.get("state"))
                .and_then(|s| s.as_str());
            let err_msg = obj
                .data
                .get("status")
                .and_then(|s| s.get("applicationState"))
                .and_then(|a| a.get("errorMessage"))
                .and_then(|s| s.as_str())
                .map(|s| {
                    let mut t = s.to_string();
                    if t.len() > 400 {
                        t.truncate(400);
                    }
                    t
                });
            let execution_attempts = obj
                .data
                .get("status")
                .and_then(|s| s.get("executionAttempts"))
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let last_submission = obj
                .data
                .get("status")
                .and_then(|s| s.get("lastSubmissionAttemptTime"))
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let now = k8s_openapi::jiff::Timestamp::now();
            let (mut phase, mut reason) =
                stream_state(state, execution_attempts, last_submission.as_deref(), now);
            let mut last_error = err_msg;

            let recoveries = app
                .metadata
                .annotations
                .as_ref()
                .and_then(|a| a.get(PENDING_RERUN_ANNOTATION))
                .and_then(|v| v.parse::<i64>().ok())
                .unwrap_or(0);
            let created = obj
                .metadata
                .creation_timestamp
                .as_ref()
                .map(|t| t.0.as_second());

            if state == Some("PENDING_RERUN") {
                let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &compute);
                let selector = format!("sparkoperator.k8s.io/app-name={name}");
                let pod_count = pods
                    .list(&ListParams::default().labels(&selector))
                    .await?
                    .items
                    .len();
                if pending_rerun_is_wedged(state, pod_count, created, now.as_second()) {
                    if recoveries >= PENDING_RERUN_MAX_RECOVERIES {
                        phase = "Failed";
                        reason = "Failed";
                        last_error = Some(format!(
                            "the Spark application stayed in PENDING_RERUN with no pods after \
                             {PENDING_RERUN_MAX_RECOVERIES} resubmissions"
                        ));
                    } else {
                        let mut annotations = serde_json::Map::new();
                        annotations.insert(
                            PENDING_RERUN_ANNOTATION.to_string(),
                            serde_json::Value::String((recoveries + 1).to_string()),
                        );
                        apps.patch(
                            &name,
                            &PatchParams::default(),
                            &Patch::Merge(json!({ "metadata": { "annotations": annotations } })),
                        )
                        .await?;
                        match spark_api.delete(&name, &DeleteParams::default()).await {
                            Ok(_) => {}
                            Err(e) if is_not_found(&e) => {}
                            Err(e) => return Err(e),
                        }
                        tracing::warn!(
                            stream = %name, %namespace, recoveries = recoveries + 1,
                            "resubmitting a Spark application wedged in PENDING_RERUN"
                        );
                    }
                }
            } else if recoveries > 0 {
                apps.patch(
                    &name,
                    &PatchParams::default(),
                    &Patch::Merge(json!({
                        "metadata": { "annotations": { PENDING_RERUN_ANNOTATION: "0" } }
                    })),
                )
                .await?;
            }

            // A driver can be RUNNING while its executor cannot be scheduled. Spark keeps
            // the application healthy, so without this the stream reads as Running while
            // it processes nothing. Nova shows the Ready reason as a badge and this
            // sentence in its Last error column.
            if phase == "Running" && reason == "Running" {
                let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &compute);
                let selector = format!("sparkoperator.k8s.io/app-name={name},spark-role=executor");
                let executors = pods.list(&ListParams::default().labels(&selector)).await?;
                if let Some(sentence) = executors.items.iter().find_map(unschedulable_message) {
                    reason = "ExecutorsUnschedulable";
                    if last_error.is_none() {
                        let mut text = sentence;
                        if text.len() > 400 {
                            text.truncate(400);
                        }
                        last_error = Some(text);
                    }
                }
            }

            (
                phase.to_string(),
                reason.to_string(),
                last_error,
                Some(execution_attempts),
                last_submission,
            )
        }
        Err(e) if is_not_found(&e) => (
            "Pending".to_string(),
            "Pending".to_string(),
            None,
            None,
            None,
        ),
        Err(e) => return Err(e),
    };

    patch_stream_status(
        &apps,
        &name,
        app.status.as_ref(),
        generation,
        previous,
        &phase,
        &reason,
        last_error,
        attempts,
        last_submitted_at,
    )
    .await?;
    tracing::info!(stream = %name, %namespace, %phase, %reason, "reconciled");
    // The phase comes from the `SparkApplication`'s status, and the controller now watches that
    // object, so this is a resync, not a poll.
    Ok(Action::requeue(Duration::from_secs(300)))
}

pub(crate) fn error_policy(obj: Arc<StreamApp>, err: &kube::Error, ctx: Arc<Context>) -> Action {
    crate::controller::error_policy(obj, err, ctx)
}

#[cfg(test)]
#[path = "stream_app_tests.rs"]
mod tests;
