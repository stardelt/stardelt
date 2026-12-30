use super::*;
use crate::crd::{
    SinkMode, StreamAppSpec, StreamEngine, StreamFormat, StreamRestartPolicy, StreamSink,
    StreamSource,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kube::Client;
use std::sync::{Arc, Mutex};

fn owner() -> OwnerReference {
    OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "StreamApp".into(),
        name: "orders".into(),
        uid: "uid-1".into(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

const TOKEN_URL: &str = "https://id.example.com/realms/stardelt/protocol/openid-connect/token";

fn spec(mode: SinkMode, merge_keys: Vec<&str>) -> StreamAppSpec {
    StreamAppSpec {
        source: StreamSource {
            connection_ref: Some("kafka-bus".into()),
            topic: "orders.v1".into(),
            format: StreamFormat::Json,
        },
        sink: StreamSink {
            catalog: "shared".into(),
            table: "sales.orders".into(),
            mode,
            merge_keys: merge_keys.into_iter().map(String::from).collect(),
            checkpoint_prefix: None,
        },
        engine: StreamEngine::Spark,
        owner_group: Some("analysts".into()),
        viewers: Vec::new(),
        run_as: Some("pipeline-analysts".into()),
        restart_policy: StreamRestartPolicy::Always,
        deletion_policy: DeletionPolicy::Retain,
        stopped: false,
    }
}

fn arg(args: &serde_json::Value, flag: &str) -> String {
    let arr = args.as_array().expect("arguments array");
    let i = arr
        .iter()
        .position(|v| v.as_str() == Some(flag))
        .unwrap_or_else(|| panic!("missing {flag}"));
    arr[i + 1].as_str().unwrap().to_string()
}

#[test]
fn the_job_config_map_carries_the_script() {
    let cm = job_config_map("data-compute", "orders");
    assert_eq!(cm.metadata.name.as_deref(), Some("orders-job"));
    let data = cm.data.expect("data");
    let script = data.get("stream.py").expect("stream.py");
    assert!(script.starts_with("\"\"\"A StreamApp:"), "{script}");
    assert!(script.contains("from_json"));
    assert!(
        script.contains("row_number().over(window)"),
        "a duplicate merge key must keep the row with the newest Kafka offset"
    );
    // Both sink modes must wait for the query: `append` used to return from main()
    // after `toTable()`, so the driver exited after the first batch (this ticket).
    assert_eq!(script.matches("awaitTermination").count(), 2, "{script}");
}

#[test]
fn the_merge_sink_keeps_the_newest_kafka_offset() {
    let cm = job_config_map("data-compute", "orders");
    let data = cm.data.expect("data");
    let script = data.get("stream.py").expect("stream.py");
    assert!(
        script.contains("Window.partitionBy(*keys)"),
        "the dedupe window is gone from stream_job.py: {script}"
    );
    assert!(
        script.contains(r#".orderBy(F.col("_kafka_offset").desc())"#),
        "the dedupe no longer keeps the newest Kafka offset: {script}"
    );
    assert!(
        !script.contains("dropDuplicates"),
        "dropDuplicates keeps an arbitrary row (#368); the newest offset must win: {script}"
    );
}

#[test]
fn the_job_script_hash_is_the_first_twelve_hex_of_sha256() {
    let mut hasher = Sha256::new();
    hasher.update(include_str!("stream_job.py").as_bytes());
    let expected: String = hasher
        .finalize()
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_eq!(job_script_hash(), expected);
    assert_eq!(job_script_hash().len(), 12);
}

#[test]
fn a_spark_application_carries_the_job_script_annotation() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let app = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "kafka:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let annotation = app
        .metadata
        .annotations
        .as_ref()
        .and_then(|a| a.get("stardelt.io/job-script"))
        .expect("the job script annotation");
    assert_eq!(annotation, &job_script_hash());
    assert!(
        !job_script_changed(&app),
        "the app this binary builds is current"
    );
}

#[test]
fn an_application_from_an_older_binary_is_resubmitted() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let app = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "kafka:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");

    let mut missing = app.clone();
    missing.metadata.annotations = None;
    assert!(
        job_script_changed(&missing),
        "an application without the annotation predates it and must be resubmitted"
    );

    let mut stale = app.clone();
    stale.metadata.annotations = Some(BTreeMap::from([(
        "stardelt.io/job-script".to_string(),
        "000000000000".to_string(),
    )]));
    assert!(
        job_script_changed(&stale),
        "a different hash means a script this binary does not carry"
    );
}

#[tokio::test]
async fn a_running_application_with_an_older_job_script_is_deleted() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            if path.contains("/namespaces/data/sparkapplications/") {
                // Upgrade check: nothing left in the platform namespace after the move.
                return (
                    404,
                    r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
                );
            }
            return (
                200,
                json!({
                    "apiVersion": "sparkoperator.k8s.io/v1beta2",
                    "kind": "SparkApplication",
                    "metadata": {
                        "name": "orders",
                        "namespace": "data-compute",
                        "labels": {"app.kubernetes.io/managed-by": "stardelt-operator"},
                        "annotations": {"stardelt.io/job-script": "000000000000"},
                    },
                })
                .to_string(),
            );
        }
        if method == "DELETE" && path.contains("/sparkapplications/orders") {
            return (
                200,
                r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
            );
        }
        if method == "PATCH" && path.contains("/streamapps/orders") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"topic":"orders.v1","format":"json"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge"},"engine":"spark"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data"}}"#.into(),
            )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
            log.contains(
                "DELETE /apis/sparkoperator.k8s.io/v1beta2/namespaces/data-compute/sparkapplications/orders"
            ),
            "a stale job script must delete the application: {log}"
        );
}

#[tokio::test]
async fn a_terminating_driver_pod_holds_a_resubmit_back() {
    // After the script-hash delete the application is gone, but the old driver pod can
    // still be terminating and invisible to the label list. Re-applying now makes
    // `spark-submit` fail with "driver pod already exist" (operator#378).
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods") {
            return (200, r#"{"items":[]}"#.into());
        }
        if method == "GET" && path.ends_with("/pods/orders-driver") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"orders-driver","namespace":"data-compute","deletionTimestamp":"2026-11-08T19:46:00Z"},"status":{"phase":"Running"}}"#.into(),
                );
        }
        if method != "GET" && path.contains("/sparkapplications/orders") {
            // Only reached when the wait is broken: the reconcile must not write here.
            return (
                200,
                json!({
                    "apiVersion": "sparkoperator.k8s.io/v1beta2",
                    "kind": "SparkApplication",
                    "metadata": {"name": "orders", "namespace": "data-compute"},
                })
                .to_string(),
            );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if path.contains("/streamapps/orders") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"topic":"orders.v1","format":"json"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge"},"engine":"spark"}}"#.into(),
                );
        }
        (
                200,
                r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data"}}"#.into(),
            )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        !log.contains("POST /apis/sparkoperator.k8s.io/")
            && !log.contains("PATCH /apis/sparkoperator.k8s.io/"),
        "a terminating driver pod must hold the resubmit back: {log}"
    );
}

#[test]
fn the_application_is_cluster_mode_and_mounts_the_job() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let app = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "kafka:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(app.types.as_ref().unwrap().kind, "SparkApplication");
    assert_eq!(app.data["spec"]["mode"], "cluster");
    assert_eq!(
        app.data["spec"]["mainApplicationFile"],
        "local:///opt/job/stream.py"
    );
    let driver_mounts = &app.data["spec"]["driver"]["volumeMounts"];
    assert_eq!(driver_mounts[0]["name"], "job");
    assert_eq!(driver_mounts[0]["mountPath"], "/opt/job");
    let executor_mounts = &app.data["spec"]["executor"]["volumeMounts"];
    assert_eq!(executor_mounts[0]["name"], "job");
    assert_eq!(executor_mounts[0]["mountPath"], "/opt/job");
    assert_eq!(
        app.data["spec"]["volumes"][0]["configMap"]["name"],
        "orders-job"
    );
}

#[test]
fn merge_sink_passes_the_keys_and_append_sink_does_not() {
    let merge = spec(SinkMode::Merge, vec!["a", "b"]);
    let m = spark_application(
        "data-compute",
        "data",
        "orders",
        &merge,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(arg(&m.data["spec"]["arguments"], "--merge-keys"), "a,b");

    let append = spec(SinkMode::Append, vec![]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &append,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(arg(&a.data["spec"]["arguments"], "--merge-keys"), "");
}

#[test]
fn restart_policy_maps_to_the_application() {
    let mut always = spec(SinkMode::Merge, vec!["id"]);
    always.restart_policy = StreamRestartPolicy::Always;
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &always,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(a.data["spec"]["restartPolicy"]["type"], "Always");

    let mut failure = spec(SinkMode::Merge, vec!["id"]);
    failure.restart_policy = StreamRestartPolicy::OnFailure;
    let f = spark_application(
        "data-compute",
        "data",
        "orders",
        &failure,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(f.data["spec"]["restartPolicy"]["type"], "OnFailure");
}

#[test]
fn internal_bootstrap_points_at_the_platform_bus() {
    assert_eq!(
        internal_bootstrap("stardelt"),
        "kafka-kafka-bootstrap.stardelt.svc.cluster.local:9092"
    );
}

#[test]
fn a_cleared_error_is_an_explicit_null_in_the_patch() {
    let patch = status_patch("Running", "Running", Some(4), None, None, Some(1), None);
    assert_eq!(patch["lastError"], serde_json::Value::Null);
    assert!(
        patch.get("lastError").is_some(),
        "the key must be present; a merge patch that omits it keeps the old sentence"
    );
    assert_eq!(patch["phase"], "Running");

    let with_error = status_patch(
        "Failed",
        "Failed",
        Some(4),
        None,
        Some("boom".into()),
        Some(1),
        None,
    );
    assert_eq!(with_error["lastError"], "boom");
}

#[test]
fn kafka_topic_is_a_strimzi_topic_for_the_cluster() {
    let topic = kafka_topic(
        "measurements",
        "pegelonline.measurements",
        &owner(),
        DeletionPolicy::Delete,
    );
    assert_eq!(
        topic.types.as_ref().unwrap().api_version,
        "kafka.strimzi.io/v1"
    );
    assert_eq!(topic.types.as_ref().unwrap().kind, "KafkaTopic");
    assert_eq!(
        topic.metadata.name.as_deref(),
        Some("pegelonline.measurements")
    );
    assert_eq!(topic.data["spec"]["topicName"], "pegelonline.measurements");
    assert_eq!(
        topic
            .metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("strimzi.io/cluster")),
        Some(&"kafka".to_string())
    );
    assert_eq!(topic.data["spec"]["replicas"], 1);
    assert_eq!(topic.metadata.owner_references, Some(vec![owner()]));
}

#[test]
fn a_retained_topic_carries_no_owner_reference() {
    let topic = kafka_topic(
        "measurements",
        "pegelonline.measurements",
        &owner(),
        DeletionPolicy::Retain,
    );
    assert!(
        topic.metadata.owner_references.is_none(),
        "a retained topic must outlive its StreamApp, so the garbage collector must not own it (D18)"
    );
    assert_eq!(topic.data["spec"]["topicName"], "pegelonline.measurements");
    assert_eq!(topic.data["spec"]["partitions"], 1);
    assert_eq!(topic.data["spec"]["replicas"], 1);
}

#[test]
fn an_illegal_topic_name_moves_to_spec_topic_name() {
    let topic = kafka_topic("orders", "orders_v1", &owner(), DeletionPolicy::Retain);
    assert_eq!(topic.metadata.name.as_deref(), Some("stream-orders"));
    assert_eq!(topic.data["spec"]["topicName"], "orders_v1");
}

#[test]
fn an_existing_owner_of_the_topic_is_found() {
    // Ticket #325 specified "orders.v1" here, but '.' is legal per the ticket's
    // own topic_resource_name so the resource would be named "orders.v1" (not
    // "stream-producer"). Use an illegal topic name (underscore) to exercise the
    // case where the KafkaTopic resource name differs from spec.topicName.
    let other = kafka_topic("producer", "orders_v1", &owner(), DeletionPolicy::Retain);
    assert_eq!(
        topic_owner(&[other], "orders_v1").as_deref(),
        Some("stream-producer")
    );
    assert_eq!(topic_owner(&[], "orders_v1"), None);
}

#[test]
fn an_identical_kafka_topic_satisfies_the_requirement() {
    // What the operator would apply, and what the demo applied by hand: same topic,
    // same spec, a different object name.
    let desired = kafka_topic(
        "pegelonline-continuous",
        "pegelonline.continuous",
        &owner(),
        DeletionPolicy::Retain,
    );
    let mut same = kafka_topic(
        "pegelonline-continuous",
        "pegelonline.continuous",
        &owner(),
        DeletionPolicy::Retain,
    );
    same.metadata.name = Some("pegelonline-continuous".into());
    same.metadata.owner_references = None;
    assert!(topic_satisfied(
        &[same.clone()],
        "pegelonline.continuous",
        &desired
    ));

    // A different retention is a real conflict: the warning must stay.
    let mut different = same;
    different.data["spec"]["config"]["retention.ms"] = serde_json::json!("86400000");
    assert!(!topic_satisfied(
        &[different],
        "pegelonline.continuous",
        &desired
    ));
    assert!(!topic_satisfied(&[], "pegelonline.continuous", &desired));
}

#[test]
fn restart_policy_carries_the_v2_retry_fields() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let rp = &a.data["spec"]["restartPolicy"];
    assert_eq!(rp["type"], "Always");
    assert_eq!(rp["onFailureRetries"], 3);
    assert_eq!(rp["onFailureRetryInterval"], 10);
    assert_eq!(rp["onSubmissionFailureRetries"], 3);
    assert_eq!(rp["onSubmissionFailureRetryInterval"], 10);
}

#[test]
fn the_checkpoint_defaults_to_the_namespace_and_name() {
    let mut s = spec(SinkMode::Merge, vec!["id"]);
    s.sink.checkpoint_prefix = None;
    assert_eq!(
        checkpoint_for(&s, "stardelt", "orders"),
        "s3a://lakehouse/checkpoints/stardelt/orders"
    );
    s.sink.checkpoint_prefix = Some("team/orders".into());
    assert_eq!(
        checkpoint_for(&s, "stardelt", "orders"),
        "s3a://lakehouse/team/orders"
    );
}

#[test]
fn a_stream_without_run_as_uses_the_owner_group() {
    let mut s = spec(SinkMode::Merge, vec!["id"]);
    s.run_as = None;
    s.owner_group = Some("analysts".into());
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let env = a.data["spec"]["driver"]["env"].as_array().expect("env");
    let client_id = env
        .iter()
        .find(|e| e["name"] == "CATALOG_CLIENT_ID")
        .expect("CATALOG_CLIENT_ID");
    assert_eq!(
        client_id["valueFrom"]["secretKeyRef"]["name"],
        "sp-pipeline-analysts"
    );
    let client_secret = env
        .iter()
        .find(|e| e["name"] == "CATALOG_CLIENT_SECRET")
        .expect("CATALOG_CLIENT_SECRET");
    assert_eq!(
        client_secret["valueFrom"]["secretKeyRef"]["name"],
        "sp-pipeline-analysts"
    );

    s.owner_group = None;
    let err = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .unwrap_err();
    assert!(err.contains("runAs"), "{err}");
}

#[test]
fn the_driver_carries_catalog_and_s3_env_with_no_env_from() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let driver = &a.data["spec"]["driver"];
    assert!(
        driver.get("envFrom").is_none(),
        "driver must not use envFrom"
    );
    let env = driver["env"].as_array().expect("env array");
    let names: Vec<&str> = env.iter().map(|e| e["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "CATALOG_CLIENT_ID",
            "CATALOG_CLIENT_SECRET",
            "CATALOG_TOKEN_URL",
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_REGION",
        ]
    );
}

#[test]
fn secret_backed_driver_env_uses_secret_key_refs_never_literal_values() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let env = a.data["spec"]["driver"]["env"].as_array().expect("env");
    let secret_backed = [
        ("CATALOG_CLIENT_ID", "sp-pipeline-analysts", "client-id"),
        (
            "CATALOG_CLIENT_SECRET",
            "sp-pipeline-analysts",
            "client-secret",
        ),
        (
            "AWS_ACCESS_KEY_ID",
            crate::prerequisites::S3_SECRET,
            "access-key",
        ),
        (
            "AWS_SECRET_ACCESS_KEY",
            crate::prerequisites::S3_SECRET,
            "secret-key",
        ),
        ("AWS_REGION", crate::prerequisites::S3_SECRET, "region"),
    ];
    for (name, secret, key) in secret_backed {
        let entry = env
            .iter()
            .find(|e| e["name"] == name)
            .unwrap_or_else(|| panic!("missing {name}"));
        assert!(
            entry.get("value").is_none(),
            "{name} must not be a literal value"
        );
        assert_eq!(
            entry["valueFrom"]["secretKeyRef"]["name"], secret,
            "{name} secret"
        );
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["key"], key, "{name} key");
    }
    let token = env
        .iter()
        .find(|e| e["name"] == "CATALOG_TOKEN_URL")
        .expect("CATALOG_TOKEN_URL");
    assert_eq!(token["value"], TOKEN_URL);
    assert!(token.get("valueFrom").is_none());

    // The executor needs the same catalog identity for token refresh (#341).
    // Secret-backed values are injected as secretKeyRefs (never literal); the token URL
    // is not secret-backed and is injected as a plain executor env var.
    let conf = &a.data["spec"]["sparkConf"];
    let executor_secret_backed = [
        (
            "spark.kubernetes.executor.secretKeyRef.CATALOG_CLIENT_ID",
            "sp-pipeline-analysts:client-id",
        ),
        (
            "spark.kubernetes.executor.secretKeyRef.CATALOG_CLIENT_SECRET",
            "sp-pipeline-analysts:client-secret",
        ),
    ];
    for (key, ref_value) in executor_secret_backed {
        assert!(
            conf.get(key).is_some(),
            "executor catalog identity missing: {key}"
        );
        assert_eq!(
            conf[key], ref_value,
            "{key} must reference the principal Secret, not a literal secret value"
        );
    }
    assert_eq!(
        conf["spark.executorEnv.CATALOG_TOKEN_URL"], TOKEN_URL,
        "executor needs the catalog token URL"
    );
}

#[test]
fn the_application_uses_the_jars_baked_in_the_image() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(a.data["spec"]["sparkVersion"], "4.1.4");
    // The image carries the Iceberg runtime and the Kafka connector (platform#601).
    // Resolving either through `spark.jars.packages` would download Scala 2.12 / Spark
    // 3.5 coordinates into a Scala 2.13 / Spark 4.1.4 runtime at submit time.
    assert!(
        a.data["spec"]["sparkConf"]
            .get("spark.jars.packages")
            .is_none(),
        "the StreamApp driver must not fetch jars: {:?}",
        a.data["spec"]["sparkConf"]
    );
    assert_eq!(
        a.data["spec"]["sparkConf"]["spark.sql.extensions"],
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    );
}

#[test]
fn the_stream_has_room_above_the_jvm_heap() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    for part in ["driver", "executor"] {
        assert_eq!(a.data["spec"][part]["coreRequest"], "250m", "{part}");
        assert_eq!(a.data["spec"][part]["memory"], "2g", "{part}");
        assert_eq!(a.data["spec"][part]["memoryOverhead"], "1g", "{part}");
    }
}

#[test]
fn spark_conf_carries_s3a_and_sink_catalog_s3_endpoints() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    let conf = &a.data["spec"]["sparkConf"];
    assert_eq!(
        conf["spark.hadoop.fs.s3a.endpoint"],
        "http://seaweedfs-s3.data.svc.cluster.local:8333"
    );
    assert_eq!(conf["spark.hadoop.fs.s3a.path.style.access"], "true");
    assert_eq!(
        conf["spark.hadoop.fs.s3a.aws.credentials.provider"],
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    );
    // The access and secret keys come from the driver environment at runtime; a
    // literal `${env:...}` here is not expanded by Hadoop and signs with a bogus key.
    assert!(conf.get("spark.hadoop.fs.s3a.access.key").is_none());
    assert!(conf.get("spark.hadoop.fs.s3a.secret.key").is_none());
    assert_eq!(
        conf["spark.kubernetes.executor.secretKeyRef.AWS_ACCESS_KEY_ID"],
        "stardelt-s3-creds:access-key"
    );
    assert_eq!(
        conf["spark.kubernetes.executor.secretKeyRef.AWS_SECRET_ACCESS_KEY"],
        "stardelt-s3-creds:secret-key"
    );
    assert_eq!(
        conf["spark.kubernetes.executor.secretKeyRef.AWS_REGION"],
        "stardelt-s3-creds:region"
    );
    assert_eq!(
        conf["spark.sql.catalog.shared.s3.endpoint"],
        "http://seaweedfs-s3.data.svc.cluster.local:8333"
    );
    assert_eq!(
        conf["spark.sql.catalog.shared.s3.path-style-access"],
        "true"
    );
}

#[test]
fn the_application_runs_in_compute_with_platform_uris() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    assert_eq!(
        a.metadata.namespace.as_deref(),
        Some("data-compute"),
        "the workload lives in the compute namespace"
    );
    // URIs stay platform-scoped so the moved stream talks to the same services.
    let conf = &a.data["spec"]["sparkConf"];
    for key in [
        "spark.hadoop.fs.s3a.endpoint",
        "spark.sql.catalog.shared.s3.endpoint",
    ] {
        assert_eq!(
            conf[key], "http://seaweedfs-s3.data.svc.cluster.local:8333",
            "{key} must use the platform FQDN"
        );
    }
    let args = a.data["spec"]["arguments"].as_array().expect("arguments");
    assert!(
        args.iter()
            .any(|v| v == "http://lakekeeper.data.svc.cluster.local:8181/catalog"),
        "the catalog URI keeps the platform namespace: {args:?}"
    );
    // The controller maps the compute application back to its StreamApp through
    // these labels: no owner reference can link the two namespaces (#3084).
    assert_eq!(
        a.metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("stardelt.io/stream")),
        Some(&"orders".to_string())
    );
    assert_eq!(
        a.metadata
            .labels
            .as_ref()
            .and_then(|l| l.get("stardelt.io/stream-namespace")),
        Some(&"data".to_string())
    );
    // The Spark operator copies these onto the driver and executor pods, where
    // the pod mapper reads them first (review on #3471).
    for section in ["driver", "executor"] {
        assert_eq!(
            a.data["spec"][section]["labels"],
            stream_pod_labels("orders", "data"),
            "{section} pods must carry the stream mapping labels"
        );
        assert_eq!(
            a.data["spec"][section]["labels"]["stardelt.io/stream"], "orders",
            "{section} label key must be the literal stream label"
        );
        assert_eq!(
            a.data["spec"][section]["labels"]["stardelt.io/stream-namespace"], "data",
            "{section} label key must be the literal stream-namespace label"
        );
    }
}

#[test]
fn stream_of_spark_application_maps_a_compute_app_to_its_platform_stream() {
    let app: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {
            "name": "orders",
            "namespace": "data-compute",
            "labels": {
                "stardelt.io/stream": "orders",
                "stardelt.io/stream-namespace": "data",
            },
        },
    }))
    .expect("app");
    assert_eq!(
        stream_of_spark_application(&app),
        Some(ObjectRef::new("orders").within("data"))
    );

    // A label-less application (a pre-move platform copy the upgrade path has not
    // deleted yet) maps to nothing: the watch ignores it and the upgrade branch
    // deletes it by direct lookup instead.
    let legacy: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {"name": "orders", "namespace": "data"},
    }))
    .expect("app");
    assert_eq!(stream_of_spark_application(&legacy), None);

    let unlabelled: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {"name": "orders"},
    }))
    .expect("app");
    assert_eq!(stream_of_spark_application(&unlabelled), None);
}

#[test]
fn stream_of_pod_prefers_the_propagated_stream_labels() {
    // Compute-namespace pods carry the SparkApplication's labels (the Spark operator
    // propagates them to driver and executor pods), which name the platform
    // namespace the pod's own namespace cannot.
    let compute: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "orders-driver",
            "namespace": "data-compute",
            "labels": {
                "sparkoperator.k8s.io/app-name": "orders",
                "stardelt.io/stream": "orders",
                "stardelt.io/stream-namespace": "data",
            },
        },
    }))
    .expect("pod");
    assert_eq!(
        stream_of_pod(&compute),
        Some(ObjectRef::new("orders").within("data"))
    );
}

#[tokio::test]
async fn mirror_secret_copies_data_and_labels() {
    let (client, requests) = mock_client(|method, path, body| {
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"type":"Opaque","data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/secrets/stardelt-s3-creds") {
            // The compute copy keeps the name, type and data, plus our labels.
            let mirror: serde_json::Value = serde_json::from_str(body).expect("mirror body");
            assert_eq!(mirror["metadata"]["name"], "stardelt-s3-creds");
            assert_eq!(mirror["metadata"]["namespace"], "data-compute");
            assert_eq!(
                mirror["metadata"]["labels"]["stardelt.io/mirrored-from"],
                "data"
            );
            assert_eq!(mirror["data"]["access-key"], "eA==");
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    mirror_secret(&client, "data", "data-compute", "stardelt-s3-creds")
        .await
        .expect("mirror");
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("namespaces/data/secrets/stardelt-s3-creds"),
        "{log}"
    );
    assert!(
        log.contains("namespaces/data-compute/secrets/stardelt-s3-creds"),
        "{log}"
    );
}

fn stream_app(stopped: bool) -> StreamApp {
    StreamApp {
        metadata: ObjectMeta {
            name: Some("orders".into()),
            namespace: Some("data".into()),
            uid: Some("uid-1".into()),
            generation: Some(1),
            ..Default::default()
        },
        spec: StreamAppSpec {
            stopped,
            ..spec(SinkMode::Merge, vec!["id"])
        },
        status: None,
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
            let (status, document) = handler(&method, &path, &body);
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

#[tokio::test]
async fn stopped_stream_deletes_the_application_and_reports_stopped() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "PATCH" && path.contains("/streamapps/orders") && !path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Stopped"}}"#.into(),
                );
        }
        if method == "DELETE" && path.contains("/sparkapplications/") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Stopped"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(true)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("PATCH"), "{log}");
    assert!(log.contains("\"phase\":\"Stopped\""), "{log}");
    assert!(
        log.contains("namespaces/data-compute/sparkapplications/orders"),
        "a stopped stream deletes the compute application: {log}"
    );
}

#[tokio::test]
async fn an_unchanged_stream_status_is_not_patched() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "PATCH" && path.contains("/streamapps/orders") && !path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if method == "DELETE" && path.contains("/sparkapplications/") {
            return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","message":"not found","reason":"NotFound","code":404}"#.into(),
                );
        }
        (
            200,
            r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let mut app = stream_app(true);
    app.status = Some(
        serde_json::from_value(json!({
            "phase": "Stopped",
            "conditions": [{
                "type": "Ready",
                "status": "False",
                "reason": "Stopped",
                "lastTransitionTime": "t0",
                "observedGeneration": 1
            }],
            "observedGeneration": 1
        }))
        .expect("deserialize StreamAppStatus"),
    );
    let action = reconcile_stream_app(Arc::new(app), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        !log.contains("/status"),
        "an unchanged status must not be patched: {log}"
    );
}

#[tokio::test]
async fn a_terminal_spark_state_becomes_failed_with_its_message() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/namespaces/data/sparkapplications/orders") {
            // Upgrade check: nothing left in the platform namespace after the move.
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/secrets/sp-pipeline-analysts") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-pipeline-analysts","namespace":"data"},"data":{"client-id":"eA==","client-secret":"eA=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute"},"status":{"applicationState":{"state":"FAILED","errorMessage":"boom"}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/streamapps/orders") && !path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/streamapps/orders/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Failed","lastError":"boom"}}"#.into(),
                );
        }
        if method == "PATCH" || method == "POST" || method == "PUT" || method == "CREATE" {
            if path.contains("/secrets/") {
                return (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"mirrored","namespace":"data-compute"}}"#.into(),
                    );
            }
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Failed\""), "{log}");
    assert!(
        log.contains("\"lastError\":\"boom\"") || log.contains("boom"),
        "{log}"
    );
}

#[tokio::test]
async fn a_wedged_pending_rerun_application_is_resubmitted() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/namespaces/data/sparkapplications/orders") {
            // Upgrade check: nothing left in the platform namespace after the move.
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/secrets/sp-pipeline-analysts") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-pipeline-analysts","namespace":"data"},"data":{"client-id":"eA==","client-secret":"eA=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute","creationTimestamp":"2020-01-01T00:00:00Z"},"status":{"applicationState":{"state":"PENDING_RERUN"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods") {
            return (
                200,
                r#"{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}"#.into(),
            );
        }
        if method == "PATCH" && path.contains("/streamapps/orders/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Pending"}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/streamapps/") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/configmaps/") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data-compute"}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/secrets/") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"mirrored","namespace":"data-compute"}}"#.into(),
                );
        }
        if method == "PATCH" || method == "POST" {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(
        log.contains("DELETE") && log.contains("/sparkapplications/orders"),
        "{log}"
    );
    assert!(log.contains("pending-rerun-recoveries"), "{log}");
    assert!(log.contains("\"phase\":\"Pending\""), "{log}");
}

#[tokio::test]
async fn a_wedged_pending_rerun_application_stops_after_three_resubmissions() {
    let mut app = stream_app(false);
    app.metadata.annotations = Some(std::collections::BTreeMap::from([(
        PENDING_RERUN_ANNOTATION.to_string(),
        "3".to_string(),
    )]));
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/namespaces/data/sparkapplications/orders") {
            // Upgrade check: nothing left in the platform namespace after the move.
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/secrets/sp-pipeline-analysts") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-pipeline-analysts","namespace":"data"},"data":{"client-id":"eA==","client-secret":"eA=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute","creationTimestamp":"2020-01-01T00:00:00Z"},"status":{"applicationState":{"state":"PENDING_RERUN"}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/pods") {
            return (
                200,
                r#"{"apiVersion":"v1","kind":"PodList","metadata":{},"items":[]}"#.into(),
            );
        }
        if method == "PATCH" && path.contains("/streamapps/orders/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Failed"}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/streamapps/") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/configmaps/") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data-compute"}}"#.into(),
                );
        }
        if (method == "PATCH" || method == "POST") && path.contains("/secrets/") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"mirrored","namespace":"data-compute"}}"#.into(),
                );
        }
        if method == "PATCH" || method == "POST" {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(app), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(!log.contains("DELETE "), "{log}");
    assert!(log.contains("\"phase\":\"Failed\""), "{log}");
    assert!(log.contains("PENDING_RERUN"), "{log}");
}

#[test]
fn pending_rerun_needs_no_pod_and_two_minutes() {
    assert!(pending_rerun_is_wedged(
        Some("PENDING_RERUN"),
        0,
        Some(0),
        121
    ));
    assert!(!pending_rerun_is_wedged(
        Some("PENDING_RERUN"),
        1,
        Some(0),
        999
    ));
    assert!(!pending_rerun_is_wedged(
        Some("PENDING_RERUN"),
        0,
        None,
        999
    ));
    assert!(!pending_rerun_is_wedged(Some("RUNNING"), 0, Some(0), 999));
}

#[test]
fn a_recovery_waits_for_the_old_pods() {
    assert!(recovery_must_wait(true, 1));
    assert!(!recovery_must_wait(true, 0));
    assert!(
        !recovery_must_wait(false, 1),
        "a live app is never held back"
    );
}

#[test]
fn a_pod_label_maps_it_to_its_stream() {
    let pod: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {
            "name": "orders-driver",
            "namespace": "data",
            "labels": {"sparkoperator.k8s.io/app-name": "orders"},
        },
    }))
    .expect("pod");
    assert_eq!(
        stream_of_pod(&pod),
        Some(ObjectRef::new("orders").within("data"))
    );

    let unlabelled: Pod = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"name": "orders-driver", "namespace": "data"},
    }))
    .expect("pod");
    assert_eq!(stream_of_pod(&unlabelled), None);
}

#[test]
fn a_pending_executor_reports_the_scheduler_message() {
    use k8s_openapi::api::core::v1::{Pod, PodCondition, PodStatus};
    let pod = |phase: &str, scheduled: &str, message: Option<&str>| Pod {
        status: Some(PodStatus {
            phase: Some(phase.into()),
            conditions: Some(vec![PodCondition {
                type_: "PodScheduled".into(),
                status: scheduled.into(),
                message: message.map(str::to_string),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let why = Some("0/1 nodes are available: 1 Insufficient cpu.");
    assert_eq!(
        unschedulable_message(&pod("Pending", "False", why)).as_deref(),
        why
    );
    assert_eq!(
        unschedulable_message(&pod("Pending", "False", None)).as_deref(),
        Some("the executor is not schedulable")
    );
    assert!(unschedulable_message(&pod("Pending", "True", None)).is_none());
    assert!(unschedulable_message(&pod("Running", "True", None)).is_none());
    assert!(unschedulable_message(&Pod::default()).is_none());
}

#[tokio::test]
async fn a_crash_looping_running_application_reports_restarting() {
    let recent = k8s_openapi::jiff::Timestamp::now().to_string();
    let (client, requests) = mock_client(move |method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/namespaces/data/sparkapplications/orders") {
            // Upgrade check: nothing left in the platform namespace after the move.
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/secrets/sp-pipeline-analysts") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-pipeline-analysts","namespace":"data"},"data":{"client-id":"eA==","client-secret":"eA=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                200,
                format!(
                    r#"{{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{{"name":"orders","namespace":"data-compute"}},"status":{{"applicationState":{{"state":"RUNNING","errorMessage":"boom"}},"executionAttempts":4,"lastSubmissionAttemptTime":"{recent}"}}}}"#
                ),
            );
        }
        if method == "PATCH" && path.contains("/streamapps/orders") && !path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/streamapps/orders/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Running","lastError":"boom"}}"#.into(),
                );
        }
        if method == "PATCH" || method == "POST" || method == "PUT" || method == "CREATE" {
            if path.contains("/secrets/") {
                return (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"mirrored","namespace":"data-compute"}}"#.into(),
                    );
            }
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Running\""), "{log}");
    assert!(log.contains("\"reason\":\"Restarting\""), "{log}");
    assert!(log.contains("\"lastError\":\"boom\""), "{log}");
    assert!(log.contains("\"attempts\":4"), "{log}");
    assert!(log.contains("\"lastSubmittedAt\":\"20"), "{log}");
}

#[tokio::test]
async fn a_stream_that_has_run_for_a_while_reports_running() {
    let (client, requests) = mock_client(|method, path, _body| {
        if method == "GET" && path.contains("/connections/kafka-bus") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Connection","metadata":{"name":"kafka-bus","namespace":"data"},"spec":{"scope":"group","ownerGroup":"a","type":"kafka","config":{"bootstrapServers":"kafka:9092"},"secret":{"name":"s","keys":["token"]}}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/namespaces/data/sparkapplications/orders") {
            // Upgrade check: nothing left in the platform namespace after the move.
            return (
                404,
                r#"{"kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            );
        }
        if method == "GET" && path.contains("/secrets/stardelt-s3-creds") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds","namespace":"data"},"data":{"access-key":"eA==","secret-key":"eA==","region":"ZQ=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/secrets/sp-pipeline-analysts") {
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-pipeline-analysts","namespace":"data"},"data":{"client-id":"eA==","client-secret":"eA=="}}"#.into(),
                );
        }
        if method == "GET" && path.contains("/sparkapplications/orders") {
            return (
                    200,
                    r#"{"apiVersion":"sparkoperator.k8s.io/v1beta2","kind":"SparkApplication","metadata":{"name":"orders","namespace":"data-compute"},"status":{"applicationState":{"state":"RUNNING","errorMessage":"boom"},"executionAttempts":4,"lastSubmissionAttemptTime":"2020-01-01T00:00:00Z"}}"#.into(),
                );
        }
        if method == "GET" && path.ends_with("/pods") {
            // The executor lookup: no executor is pending, so the stream stays Running.
            return (
                200,
                r#"{"apiVersion":"v1","kind":"PodList","items":[]}"#.into(),
            );
        }
        if method == "PATCH" && path.contains("/streamapps/orders") && !path.contains("/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data","finalizers":["stardelt.io/stream-app"]},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}}}"#.into(),
                );
        }
        if method == "PATCH" && path.contains("/streamapps/orders/status") {
            return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"StreamApp","metadata":{"name":"orders","namespace":"data"},"spec":{"source":{"connectionRef":"kafka-bus","topic":"orders.v1"},"sink":{"catalog":"shared","table":"sales.orders","mode":"merge","mergeKeys":["id"]}},"status":{"phase":"Running"}}"#.into(),
                );
        }
        if method == "PATCH" || method == "POST" || method == "PUT" || method == "CREATE" {
            if path.contains("/secrets/") {
                return (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"mirrored","namespace":"data-compute"}}"#.into(),
                    );
            }
            return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"orders-job","namespace":"data-compute"}}"#.into(),
                );
        }
        (
            200,
            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
        )
    });
    let ctx = Arc::new(Context::new(
        client,
        Arc::new(crate::helm::testing::RecordingRunner::default()),
    ));
    let action = reconcile_stream_app(Arc::new(stream_app(false)), ctx)
        .await
        .expect("reconcile");
    assert_eq!(action, Action::requeue(Duration::from_secs(300)));
    let log = requests.lock().expect("requests").join("\n");
    assert!(log.contains("\"phase\":\"Running\""), "{log}");
    assert!(log.contains("\"reason\":\"Running\""), "{log}");
    assert!(!log.contains("\"reason\":\"Restarting\""), "{log}");
}

#[test]
fn stream_state_reports_recovered_stream_as_running() {
    let now = k8s_openapi::jiff::Timestamp::now();
    assert_eq!(
        stream_state(Some("RUNNING"), 8, None, now),
        ("Running", "Running")
    );
    assert_eq!(
        stream_state(Some("RUNNING"), 1, Some(&now.to_string()), now),
        ("Running", "Running")
    );
    assert_eq!(
        stream_state(Some("FAILED"), 2, None, now),
        ("Failed", "Failed")
    );
    assert_eq!(
        stream_state(Some("COMPLETED"), 1, None, now),
        ("Stopped", "Stopped")
    );
}

#[test]
fn an_unschedulable_executor_is_not_ready() {
    let now = "2026-11-08T00:00:00Z";
    let running = ready_condition("Running", "Running", Some(3), None, now);
    assert_eq!(running.status, "True");
    assert_eq!(running.reason.as_deref(), Some("Running"));

    let stalled = ready_condition("Running", "ExecutorsUnschedulable", Some(3), None, now);
    assert_eq!(stalled.status, "False");
    assert_eq!(stalled.reason.as_deref(), Some("ExecutorsUnschedulable"));

    let pending = ready_condition("Pending", "Pending", Some(3), None, now);
    assert_eq!(pending.status, "False");
}

#[test]
fn ready_condition_keeps_the_time_only_while_the_status_holds() {
    let previous = Condition {
        type_: "Ready".into(),
        status: "True".into(),
        last_transition_time: Some("t1".into()),
        ..Condition::default()
    };
    let kept = ready_condition("Running", "Running", Some(3), Some(&previous), "t2");
    assert_eq!(kept.status, "True");
    assert_eq!(kept.last_transition_time.as_deref(), Some("t1"));

    let flipped = ready_condition(
        "Running",
        "ExecutorsUnschedulable",
        Some(3),
        Some(&previous),
        "t2",
    );
    assert_eq!(flipped.status, "False");
    assert_eq!(flipped.last_transition_time.as_deref(), Some("t2"));
}

#[test]
fn both_roles_declare_the_restricted_fields() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    for role in ["driver", "executor"] {
        assert_eq!(
            a.data["spec"][role]["podSecurityContext"],
            json!({"runAsNonRoot": true, "runAsUser": 185, "fsGroup": 185,
                       "seccompProfile": {"type": "RuntimeDefault"}}),
            "{role} would keep the restricted violation"
        );
        assert_eq!(
            a.data["spec"][role]["securityContext"],
            json!({"allowPrivilegeEscalation": false,
                       "capabilities": {"drop": ["ALL"]},
                       "seccompProfile": {"type": "RuntimeDefault"}}),
            "{role} would keep the restricted violation"
        );
    }
}

#[test]
fn the_executor_runs_as_the_token_less_spark_executor_service_account() {
    let s = spec(SinkMode::Merge, vec!["id"]);
    let a = spark_application(
        "data-compute",
        "data",
        "orders",
        &s,
        "k:9092",
        "s3a://c/p",
        TOKEN_URL,
    )
    .expect("ok");
    // The driver runs as the platform-authored stream identity, not the shared Connect one:
    // only stardelt's `stream_job.py` runs there, which is what makes the executor's
    // `sp-pipeline-*` catalog Secret read safe (platform#1210 option B).
    assert_eq!(
        a.data["spec"]["driver"]["serviceAccount"],
        "spark-stream-driver"
    );
    assert_ne!(
        a.data["spec"]["driver"]["serviceAccount"], "spark-connect",
        "the shared Connect identity must never run user-reachable stream code (#1210)"
    );
    assert_eq!(
        a.data["spec"]["executor"]["serviceAccount"],
        crate::spark::EXECUTOR
    );
    assert_eq!(
        a.data["spec"]["executor"]["serviceAccount"],
        "spark-executor"
    );
}
