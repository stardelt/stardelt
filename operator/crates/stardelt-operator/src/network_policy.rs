//! The catalog's ingress policy (`design/operator-parity.md`, row `lakekeeper`): mirrors
//! stardelt-platform/manifests/lakekeeper-network-policy.yaml. Defence in depth — Lakekeeper
//! and the OPA bridge decide *what* a caller may do; this decides *who may ask at all*.

use std::collections::BTreeMap;

use k8s_openapi::api::networking::v1::{
    IPBlock, NetworkPolicy, NetworkPolicyEgressRule, NetworkPolicyIngressRule, NetworkPolicyPeer,
    NetworkPolicyPort, NetworkPolicySpec,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, LabelSelectorRequirement};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::ObjectMeta;

/// Name of the policy; the same string the platform uses, so a namespace cut over from
/// `make install` keeps one object.
pub const LAKEKEEPER_POLICY: &str = "lakekeeper-ingress";
/// The bootstrap Job's pod label (step 3): the Job's name is hashed per object store, so the
/// Job controller's `batch.kubernetes.io/job-name` label cannot be selected here.
pub const BOOTSTRAP_POD_LABEL: &str = "app.kubernetes.io/name";
pub const BOOTSTRAP_POD_VALUE: &str = "lakekeeper-bootstrap";

/// The permission store's ingress policy: OpenFGA ships without authentication, so the
/// network is what keeps every other pod from rewriting grants. Mirrors
/// stardelt-platform/manifests/openfga-network-policy.yaml.
pub const OPENFGA_POLICY: &str = "openfga-ingress";

/// The object store's unsigned ports (platform#1100). Mirrors
/// stardelt-platform/manifests/seaweedfs-network-policy.yaml.
pub const SEAWEEDFS_POLICY: &str = "seaweedfs-internal";

/// The object store's S3 gateway ingress policy (stardelt/stardelt#4148, slice 5 of #3098).
/// Mirrors stardelt-platform/manifests/seaweedfs-s3-network-policy.yaml (D44).
pub const SEAWEEDFS_S3_POLICY: &str = "seaweedfs-s3-ingress";
/// The S3 gateway's S3 API port.
pub const SEAWEEDFS_S3_PORT: i32 = 8333;
/// The S3 gateway's Prometheus metrics port.
pub const SEAWEEDFS_S3_METRICS_PORT: i32 = 9327;

/// The IdP's ingress policy: sign-in stays open in-cluster, metrics is gated
/// (stardelt-platform#1161).
pub const KEYCLOAK_POLICY: &str = "keycloak-ingress";

/// Nova's ingress policy (stardelt/stardelt#3720): the public port admits only the ingress
/// controller and the same-namespace in-cluster callers; the internal port admits only the
/// Trino coordinator and the metrics scraper.
pub const NOVA_POLICY: &str = "nova-ingress";
/// Nova's public HTTP port (Service `http`, the UI and API).
pub const NOVA_HTTP_PORT: i32 = 8080;
/// Nova's internal port (Service `internal`, the query-log collector).
pub const NOVA_INTERNAL_PORT: i32 = 8081;
/// The sign-in, discovery and token port. Deliberately open to every source:
/// every platform component and the ingress controller authenticate here.
pub const KEYCLOAK_HTTP_PORT: i32 = 8080;
/// The management port that serves Prometheus text (stardelt-operator#630).
pub const KEYCLOAK_MANAGEMENT_PORT: i32 = 9000;

/// Trino's coordinator ingress policy (stardelt/stardelt#4129, slice 1 of #3098): the
/// plain-HTTP port admits only Trino pods, the ingress controller namespace, Nova and
/// Superset; the HTTPS port admits only the authenticated in-cluster clients.
pub const TRINO_COORDINATOR_POLICY: &str = "trino-coordinator-ingress";
/// Trino's worker ingress policy: only Trino pods reach the worker HTTP port.
pub const TRINO_WORKER_POLICY: &str = "trino-worker-ingress";
/// Trino's HTTP port.
pub const TRINO_HTTP_PORT: i32 = 8080;
/// Trino's coordinator HTTPS port.
pub const TRINO_HTTPS_PORT: i32 = 8443;

/// Superset's web ingress policy (stardelt/stardelt#4130, slice 2 of #3098): the public
/// port admits only the ingress controller namespace and Nova.
pub const SUPERSET_POLICY: &str = "superset-ingress";
/// Superset's Redis ingress policy: only Superset's own pods reach the unauthenticated
/// bundled Redis.
pub const SUPERSET_REDIS_POLICY: &str = "superset-redis-ingress";
/// Superset's web HTTP port.
pub const SUPERSET_HTTP_PORT: i32 = 8088;
/// Superset's bundled Redis port.
pub const SUPERSET_REDIS_PORT: i32 = 6379;

/// Airflow's API server ingress policy (stardelt/stardelt#4146, slice 3 of #3098): the
/// public port admits only the ingress controller namespace, Nova and Airflow's own pods.
pub const AIRFLOW_API_SERVER_POLICY: &str = "airflow-api-server-ingress";
/// Airflow's statsd ingress policy: Airflow pods reach UDP 9125, Prometheus reaches TCP 9102.
pub const AIRFLOW_STATSD_POLICY: &str = "airflow-statsd-ingress";
/// Airflow's triggerer ingress policy: only the api-server pod reaches 8794.
pub const AIRFLOW_TRIGGERER_POLICY: &str = "airflow-triggerer-ingress";
/// Airflow's API server HTTP port.
pub const AIRFLOW_API_SERVER_PORT: i32 = 8080;
/// Airflow's statsd metrics ingest port (UDP).
pub const AIRFLOW_STATSD_INGEST_PORT: i32 = 9125;
/// Airflow's statsd exporter scrape port (TCP).
pub const AIRFLOW_STATSD_SCRAPE_PORT: i32 = 9102;
/// Airflow's triggerer port.
pub const AIRFLOW_TRIGGERER_PORT: i32 = 8794;

/// OpenBao's ingress policy (stardelt/stardelt#4146, slice 3 of #3098): 8200 admits the
/// named callers and Prometheus, 8201 only OpenBao's own server pods; 8202 stays closed.
pub const OPENBAO_POLICY: &str = "openbao-ingress";
/// OpenBao's API port.
pub const OPENBAO_API_PORT: i32 = 8200;
/// OpenBao's cluster port.
pub const OPENBAO_CLUSTER_PORT: i32 = 8201;

fn meta(name: &str, namespace: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.to_string()),
        namespace: Some(namespace.to_string()),
        ..ObjectMeta::default()
    }
}

fn peer(labels: &[(&str, &str)]) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from_iter(
                labels
                    .iter()
                    .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
            )),
            match_expressions: None,
        }),
        namespace_selector: None,
        ip_block: None::<IPBlock>,
    }
}

/// A peer selected by `key in values` in its own namespace.
fn peer_label_in(key: &str, values: &[&str]) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: None,
            match_expressions: Some(vec![LabelSelectorRequirement {
                key: key.to_string(),
                operator: "In".to_string(),
                values: Some(values.iter().map(|value| (*value).to_string()).collect()),
            }]),
        }),
        namespace_selector: None,
        ip_block: None::<IPBlock>,
    }
}

/// A peer selected by a label's presence. The Spark Operator labels every `SparkConnect` server
/// pod with `sparkoperator.k8s.io/connect-name`; the value is the CR's name (stardelt-operator#460).
fn peer_key_exists(key: &str) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: None,
            match_expressions: Some(vec![LabelSelectorRequirement {
                key: key.to_string(),
                operator: "Exists".to_string(),
                values: None,
            }]),
        }),
        namespace_selector: None,
        ip_block: None::<IPBlock>,
    }
}

/// The same pod labels in **any** namespace: the customer's Prometheus lives in its
/// own namespace, and a peer without a namespace selector matches only this policy's
/// namespace (stardelt-operator#607).
fn peer_any_namespace(labels: &[(&str, &str)]) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: None,
            match_expressions: None,
        }),
        ..peer(labels)
    }
}

/// The same peer in a **named** namespace: the public demo's sandbox lives in
/// `stardelt-demo-spark`, outside the platform namespace (stardelt/stardelt#314).
/// The compute namespace (`stardelt-compute`, stardelt/stardelt#1112) uses the same
/// shape through [`with_namespace`].
fn peer_in_namespace(namespace: &str, labels: &[(&str, &str)]) -> NetworkPolicyPeer {
    with_namespace(peer(labels), namespace)
}

/// The same peer with an explicit namespace selector: a peer without one matches only
/// this policy's namespace, so naming the policy's own namespace is a no-op while the
/// compute peers (stardelt/stardelt#1112 slice 2) admit nobody new yet.
fn with_namespace(peer: NetworkPolicyPeer, namespace: &str) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                namespace.to_string(),
            )])),
            match_expressions: None,
        }),
        ..peer
    }
}

/// The same peer, with keys and values the caller builds (a group label key carries the
/// group's own name).
fn peer_owned(labels: Vec<(&str, String)>) -> NetworkPolicyPeer {
    NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from_iter(
                labels.into_iter().map(|(k, v)| (k.to_string(), v)),
            )),
            match_expressions: None,
        }),
        namespace_selector: None,
        ip_block: None::<IPBlock>,
    }
}

/// A Kubernetes label key segment or label value: 1 to 63 bytes, ASCII alphanumeric at both
/// ends, `[A-Za-z0-9_.-]` in between.
fn label_segment(value: &str) -> bool {
    let bytes = value.as_bytes();
    let alnum = |b: &u8| b.is_ascii_alphanumeric();
    !bytes.is_empty()
        && bytes.len() <= 63
        && alnum(&bytes[0])
        && alnum(&bytes[bytes.len() - 1])
        && bytes
            .iter()
            .all(|b| alnum(b) || matches!(b, b'.' | b'_' | b'-'))
}

/// Port the Spark Connect server serves gRPC on.
pub const SPARK_CONNECT_PORT: i32 = 15002;

/// Port the Spark driver serves its executors' RPC on (`spark.driver.port`).
pub const SPARK_DRIVER_RPC_PORT: i32 = 7078;
/// Port the driver's block manager serves on (`spark.driver.port` + 1).
pub const SPARK_BLOCK_MANAGER_PORT: i32 = 7079;

/// Ingress to one `SparkConnect` server (internal#161 slice 4d): the server authenticates
/// nobody, so the network admits only the owner's pods, Nova and Airflow. The caller sets
/// the owner reference; the policy is created before the server exists.
/// Every client peer is written twice — once for the platform namespace, once for the
/// compute namespace (stardelt/stardelt#1112 slice 2) — each with an explicit
/// `namespaceSelector`. While every client still lives in the platform namespace the
/// platform half matches exactly the peers it replaces.
pub fn spark_connect_ingress(
    name: &str,
    namespace: &str,
    owner: &crate::crd::SparkClusterOwner,
) -> Result<NetworkPolicy, String> {
    let connect = format!("spc-{name}");
    if !label_segment(&connect) {
        return Err(format!(
            "`{connect}` is not a valid label value (1 to 63 characters, letters, digits, `-`, `_` and `.`, starting and ending with a letter or digit)"
        ));
    }
    let auth_name = format!("spc-{name}-auth");
    // The clients live in the platform namespace today; after #1112 moves the drivers
    // they (also) live in the compute namespace, so every peer below is written once per
    // namespace with an explicit selector. The platform half is a no-op while the policy
    // itself lives there; the compute half admits nobody new yet.
    let compute = crate::spark::compute_namespace(namespace);
    let owner_peer = match (&owner.group, &owner.user) {
        (Some(group), _) => {
            let segment = format!("group.{group}");
            if !label_segment(&segment) {
                return Err(format!(
                    "group `{group}` is not a valid label segment (1 to 63 characters, letters, digits, `-`, `_` and `.`, starting and ending with a letter or digit)"
                ));
            }
            let key = format!("stardelt.io/{segment}");
            peer_owned(vec![(&key, "true".to_string())])
        }
        (None, Some(user)) => {
            if !label_segment(user) {
                return Err(format!(
                    "user `{user}` is not a valid label value (1 to 63 characters, letters, digits, `-`, `_` and `.`, starting and ending with a letter or digit)"
                ));
            }
            peer_owned(vec![("stardelt.io/user", user.clone())])
        }
        (None, None) => return Err("the cluster names no owner".to_string()),
    };
    Ok(NetworkPolicy {
        metadata: meta(&format!("{connect}-ingress"), namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(CONNECT_POD_LABEL.to_string(), connect)])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        with_namespace(owner_peer.clone(), namespace),
                        with_namespace(peer(&[("app.kubernetes.io/name", "nova")]), namespace),
                        with_namespace(
                            peer(&[("release", "airflow"), ("component", "worker")]),
                            namespace,
                        ),
                        // The cluster's own public front (stardelt/stardelt#1826 slice 1);
                        // `spark_auth::network_policy_named` labels its pods with this name.
                        with_namespace(
                            peer(&[("app.kubernetes.io/name", auth_name.as_str())]),
                            namespace,
                        ),
                        with_namespace(owner_peer, &compute),
                        with_namespace(peer(&[("app.kubernetes.io/name", "nova")]), &compute),
                        with_namespace(
                            peer(&[("release", "airflow"), ("component", "worker")]),
                            &compute,
                        ),
                        with_namespace(
                            peer(&[("app.kubernetes.io/name", auth_name.as_str())]),
                            &compute,
                        ),
                    ]),
                    ports: Some(vec![port(SPARK_CONNECT_PORT)]),
                },
                // The cluster's own executors: Spark labels every executor pod
                // `spark-role=executor`, and they must reach the driver's RPC and
                // block-manager ports (platform#1511). The peer has no namespace selector,
                // so it matches this namespace only — the Spark operator creates the
                // executors there.
                NetworkPolicyIngressRule {
                    from: Some(vec![peer(&[("spark-role", "executor")])]),
                    ports: Some(vec![
                        port(SPARK_DRIVER_RPC_PORT),
                        port(SPARK_BLOCK_MANAGER_PORT),
                    ]),
                },
            ]),
            egress: None,
        }),
    })
}

/// The Spark Operator labels a `SparkConnect`'s server pod with the connect's name.
pub const CONNECT_POD_LABEL: &str = "sparkoperator.k8s.io/connect-name";

fn port(number: i32) -> NetworkPolicyPort {
    NetworkPolicyPort {
        port: Some(IntOrString::Int(number)),
        end_port: None,
        protocol: Some("TCP".into()),
    }
}

/// The same port with UDP: DNS answers on both transports.
fn port_udp(number: i32) -> NetworkPolicyPort {
    NetworkPolicyPort {
        port: Some(IntOrString::Int(number)),
        end_port: None,
        protocol: Some("UDP".into()),
    }
}

/// Ingress to the serving Lakekeeper pod only: the chart's db-migration Job carries
/// `name=lakekeeper` too, and `component=catalog` keeps migrations (Postgres only) out.
/// Callers are same-namespace; the metrics scraper is the one read-only peer from any
/// namespace (stardelt-operator#607). A StreamApp driver (`stardelt.io/component: stream`) and a
/// group `SparkCluster`'s driver (`sparkoperator.k8s.io/connect-name`, any value) do catalog
/// work, so both are admitted; their executors and a pipeline task pod are not.
/// The public demo's sandbox driver (`stardelt-demo-spark`) is the demo's catalog
/// client. The compute namespace (stardelt/stardelt#1112 slice 2) admits the same
/// two driver peers from `spark::compute_namespace(namespace)`: the drivers move
/// there in a later slice.
pub fn lakekeeper_ingress(namespace: &str) -> NetworkPolicy {
    let compute = crate::spark::compute_namespace(namespace);
    NetworkPolicy {
        metadata: meta(LAKEKEEPER_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    (
                        "app.kubernetes.io/name".to_string(),
                        "lakekeeper".to_string(),
                    ),
                    (
                        "app.kubernetes.io/component".to_string(),
                        "catalog".to_string(),
                    ),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[
                            ("app.kubernetes.io/name", "trino"),
                            ("app.kubernetes.io/component", "coordinator"),
                        ]),
                        peer(&[("app.kubernetes.io/name", "nova")]),
                        peer(&[("stardelt.io/component", "stream")]),
                        peer_key_exists(CONNECT_POD_LABEL),
                        peer(&[("release", "airflow"), ("component", "worker")]),
                        peer(&[(BOOTSTRAP_POD_LABEL, BOOTSTRAP_POD_VALUE)]),
                        peer(&[("app.kubernetes.io/name", "access-sync")]),
                        peer_in_namespace(
                            "stardelt-demo-spark",
                            &[("app.kubernetes.io/name", "spark-demo")],
                        ),
                        // The compute namespace (stardelt/stardelt#1112 slice 2): the group
                        // drivers and StreamApp drivers move there; the catalog admits them
                        // from the new namespace exactly as it does in-namespace above.
                        with_namespace(peer_key_exists(CONNECT_POD_LABEL), &compute),
                        with_namespace(peer(&[("stardelt.io/component", "stream")]), &compute),
                    ]),
                    ports: Some(vec![port(8181)]),
                },
                NetworkPolicyIngressRule {
                    // The OPA bridge's data API: the coordinator asks, the access sync writes.
                    from: Some(vec![
                        peer(&[
                            ("app.kubernetes.io/name", "trino"),
                            ("app.kubernetes.io/component", "coordinator"),
                        ]),
                        peer(&[("app.kubernetes.io/name", "access-sync")]),
                    ]),
                    ports: Some(vec![port(8282)]),
                },
                NetworkPolicyIngressRule {
                    // The metrics endpoint (9000): read-only, so the customer's Prometheus may
                    // scrape it from its own namespace.
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(9000)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// The permission store's ingress policy: OpenFGA ships without authentication, so the
/// network is what keeps every other pod from rewriting grants. Mirrors
/// stardelt-platform/manifests/openfga-network-policy.yaml. Lakekeeper is same-namespace;
/// the metrics scraper is the one read-only peer from any namespace (stardelt-operator#607).
pub fn openfga_ingress(namespace: &str) -> NetworkPolicy {
    NetworkPolicy {
        metadata: meta(OPENFGA_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "openfga".to_string(),
                )])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[
                            ("app.kubernetes.io/name", "lakekeeper"),
                            ("app.kubernetes.io/component", "catalog"),
                        ]),
                        peer(&[
                            ("app.kubernetes.io/name", "lakekeeper"),
                            ("app.kubernetes.io/component", "db-migration"),
                        ]),
                    ]),
                    ports: Some(vec![port(8080), port(8081)]),
                },
                NetworkPolicyIngressRule {
                    // The metrics endpoint (2112): read-only, so the customer's Prometheus may
                    // scrape it from its own namespace.
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(2112)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Ingress to the platform IdP (stardelt-platform#1161): 8080 stays open to every
/// source because every component signs in and the ingress controller is a pod;
/// 9000 answers only a scraper-labelled pod in any namespace (stardelt-operator#607).
/// Kubelet probes come from the node and are unaffected, as with `lakekeeper_ingress`.
pub fn keycloak_ingress(namespace: &str) -> NetworkPolicy {
    NetworkPolicy {
        metadata: meta(KEYCLOAK_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "keycloak".to_string(),
                )])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                // Sign-in: no `from`, so every source; the port is the restriction.
                NetworkPolicyIngressRule {
                    from: None,
                    ports: Some(vec![port(KEYCLOAK_HTTP_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(KEYCLOAK_MANAGEMENT_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Nova's ingress policy (stardelt/stardelt#3720): the Delta Sharing `allowedIps` check
/// trusts the last `X-Forwarded-For` entry, which the ingress controller overwrites, so the
/// public port admits only the ingress controller namespace (`spec.ingress.controllerNamespace`
/// / `effective_controller_namespace()`) and the same-namespace in-cluster callers that speak
/// to Nova directly (single-user notebook pods and agent pods). The internal query-log port
/// admits only the Trino coordinator and a scraper-labelled Prometheus pod in any namespace.
/// Kubelet probes come from the node and are unaffected, as with `lakekeeper_ingress`.
pub fn nova_ingress(namespace: &str, controller_namespace: &str) -> NetworkPolicy {
    let controller = NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                controller_namespace.to_string(),
            )])),
            match_expressions: None,
        }),
        ..NetworkPolicyPeer::default()
    };
    NetworkPolicy {
        metadata: meta(NOVA_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "nova".to_string(),
                )])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        controller,
                        peer(&[("component", "singleuser-server")]),
                        peer_key_exists("stardelt.io/agent-pod"),
                    ]),
                    ports: Some(vec![port(NOVA_HTTP_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[
                            ("app.kubernetes.io/name", "trino"),
                            ("app.kubernetes.io/component", "coordinator"),
                        ]),
                        peer_any_namespace(&[("app.kubernetes.io/name", "prometheus")]),
                    ]),
                    ports: Some(vec![port(NOVA_INTERNAL_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Trino's coordinator ingress policy (stardelt/stardelt#4129, slice 1 of #3098): 8080
/// admits only Trino pods, the ingress controller namespace, Nova and Superset; 8443
/// admits only the authenticated in-cluster clients (Nova, single-user notebook pods,
/// Airflow workers, pipeline task pods, demo-reset and Superset). Kubelet probes come
/// from the node and are unaffected, as with [`nova_ingress`].
pub fn trino_coordinator_ingress(namespace: &str, controller_namespace: &str) -> NetworkPolicy {
    let controller = NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                controller_namespace.to_string(),
            )])),
            match_expressions: None,
        }),
        ..NetworkPolicyPeer::default()
    };
    let mut metadata = meta(TRINO_COORDINATOR_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("app.kubernetes.io/name".to_string(), "trino".to_string()),
                    (
                        "app.kubernetes.io/component".to_string(),
                        "coordinator".to_string(),
                    ),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[("app.kubernetes.io/name", "trino")]),
                        controller,
                        peer(&[("app.kubernetes.io/name", "nova")]),
                        peer(&[("app.kubernetes.io/name", "superset")]),
                    ]),
                    ports: Some(vec![port(TRINO_HTTP_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[("app.kubernetes.io/name", "nova")]),
                        peer(&[("component", "singleuser-server")]),
                        peer(&[("release", "airflow"), ("component", "worker")]),
                        peer_label_in(
                            "app.kubernetes.io/name",
                            &[
                                PIPELINE_NOTEBOOK_LABEL,
                                PIPELINE_SPARK_PIPELINE_LABEL,
                                PIPELINE_PYTHON_LABEL,
                                PIPELINE_DBT_LABEL,
                            ],
                        ),
                        peer(&[("app.kubernetes.io/name", "demo-reset")]),
                        peer(&[("app.kubernetes.io/name", "superset")]),
                    ]),
                    ports: Some(vec![port(TRINO_HTTPS_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Trino's worker ingress policy (stardelt/stardelt#4129): only Trino pods (the
/// coordinator and peer workers) reach a worker on 8080.
pub fn trino_worker_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(TRINO_WORKER_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("app.kubernetes.io/name".to_string(), "trino".to_string()),
                    (
                        "app.kubernetes.io/component".to_string(),
                        "worker".to_string(),
                    ),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![peer(&[("app.kubernetes.io/name", "trino")])]),
                ports: Some(vec![port(TRINO_HTTP_PORT)]),
            }]),
            egress: None,
        }),
    }
}

/// Superset's web ingress policy (stardelt/stardelt#4130, slice 2 of #3098): 8088 admits
/// only the ingress controller namespace and Nova. Kubelet probes come from the node and
/// are unaffected, as with [`nova_ingress`].
pub fn superset_ingress(namespace: &str, controller_namespace: &str) -> NetworkPolicy {
    let controller = NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                controller_namespace.to_string(),
            )])),
            match_expressions: None,
        }),
        ..NetworkPolicyPeer::default()
    };
    let mut metadata = meta(SUPERSET_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("app.kubernetes.io/name".to_string(), "superset".to_string()),
                    ("app.kubernetes.io/component".to_string(), "web".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![
                    controller,
                    peer(&[("app.kubernetes.io/name", "nova")]),
                ]),
                ports: Some(vec![port(SUPERSET_HTTP_PORT)]),
            }]),
            egress: None,
        }),
    }
}

/// Superset's Redis ingress policy (stardelt/stardelt#4130): the bundled Redis runs with
/// `ALLOW_EMPTY_PASSWORD=yes`, so 6379 admits only Superset's own pods (the web/worker
/// release and the group-roles CronJob) and Redis itself.
pub fn superset_redis_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(SUPERSET_REDIS_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("app.kubernetes.io/name".to_string(), "redis".to_string()),
                    (
                        "app.kubernetes.io/instance".to_string(),
                        "superset".to_string(),
                    ),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![
                    peer(&[("app.kubernetes.io/name", "superset")]),
                    peer(&[("app.kubernetes.io/name", "superset-group-roles")]),
                    peer(&[
                        ("app.kubernetes.io/name", "redis"),
                        ("app.kubernetes.io/instance", "superset"),
                    ]),
                ]),
                ports: Some(vec![port(SUPERSET_REDIS_PORT)]),
            }]),
            egress: None,
        }),
    }
}

/// Airflow's API server ingress policy (stardelt/stardelt#4146, slice 3 of #3098): 8080
/// admits the ingress controller namespace, Nova and same-namespace `tier: airflow` pods
/// (Airflow 3's KubernetesExecutor workers and triggerer call `execution_api_server_url`);
/// that does not admit user-code `pipeline-*` or `stardelt-agent-task` pods.
pub fn airflow_api_server_ingress(namespace: &str, controller_namespace: &str) -> NetworkPolicy {
    let controller = NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                controller_namespace.to_string(),
            )])),
            match_expressions: None,
        }),
        ..NetworkPolicyPeer::default()
    };
    let mut metadata = meta(AIRFLOW_API_SERVER_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("tier".to_string(), "airflow".to_string()),
                    ("component".to_string(), "api-server".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![
                    controller,
                    peer(&[("app.kubernetes.io/name", "nova")]),
                    peer(&[("tier", "airflow")]),
                ]),
                ports: Some(vec![port(AIRFLOW_API_SERVER_PORT)]),
            }]),
            egress: None,
        }),
    }
}

/// Airflow's statsd ingress policy (stardelt/stardelt#4146): Airflow pods push metrics to
/// UDP 9125, and a Prometheus scraper in any namespace reads the exporter on TCP 9102.
pub fn airflow_statsd_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(AIRFLOW_STATSD_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("tier".to_string(), "airflow".to_string()),
                    ("component".to_string(), "statsd".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![peer(&[("tier", "airflow")])]),
                    ports: Some(vec![port_udp(AIRFLOW_STATSD_INGEST_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(AIRFLOW_STATSD_SCRAPE_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Airflow's triggerer ingress policy (stardelt/stardelt#4146): only the api-server pod
/// in the same namespace reaches 8794.
pub fn airflow_triggerer_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(AIRFLOW_TRIGGERER_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("tier".to_string(), "airflow".to_string()),
                    ("component".to_string(), "triggerer".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![peer(&[
                    ("tier", "airflow"),
                    ("component", "api-server"),
                ])]),
                ports: Some(vec![port(AIRFLOW_TRIGGERER_PORT)]),
            }]),
            egress: None,
        }),
    }
}

/// OpenBao's ingress policy (stardelt/stardelt#4146, slice 3 of #3098): 8200 admits
/// External Secrets, Nova, JupyterHub single-user notebooks and a Prometheus scraper in
/// any namespace; 8201 admits only OpenBao's own server pods; 8202 stays closed.
pub fn openbao_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(OPENBAO_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    ("app.kubernetes.io/name".to_string(), "openbao".to_string()),
                    ("component".to_string(), "server".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[("app.kubernetes.io/name", "external-secrets")]),
                        peer(&[("app.kubernetes.io/name", "nova")]),
                        peer(&[("component", "singleuser-server")]),
                        peer_any_namespace(&[("app.kubernetes.io/name", "prometheus")]),
                    ]),
                    ports: Some(vec![port(OPENBAO_API_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![peer(&[
                        ("app.kubernetes.io/name", "openbao"),
                        ("component", "server"),
                    ])]),
                    ports: Some(vec![port(OPENBAO_CLUSTER_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// The namespace-wide default-deny ingress policy (stardelt/stardelt#4208, slice 7 of
/// #3098): selects every pod in the namespace and admits no ingress. The component
/// policies stay additive, so every allowed path must be named by one of them.
pub const DEFAULT_DENY_INGRESS_POLICY: &str = "default-deny-ingress";

/// The namespace-wide default-deny ingress policy. Mirrors
/// `platform/manifests/default-deny-ingress-network-policy.yaml`.
pub fn default_deny_ingress(namespace: &str) -> NetworkPolicy {
    let mut metadata = meta(DEFAULT_DENY_INGRESS_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: None,
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: None,
            egress: None,
        }),
    }
}

/// The control plane's ingress policies (stardelt/stardelt#4207, slice 6 of #3098): each
/// selects its pods by label and gates every serving port on the ports the webhooks and
/// Prometheus need. Mirrors stardelt-platform/manifests/control-plane-network-policy.yaml.
pub const CNPG_OPERATOR_POLICY: &str = "cnpg-operator-ingress";
/// External Secrets operator policy.
pub const EXTERNAL_SECRETS_POLICY: &str = "external-secrets-ingress";
/// Spark Operator policy.
pub const SPARK_OPERATOR_POLICY: &str = "spark-operator-ingress";
/// Strimzi cluster operator policy.
pub const STRIMZI_OPERATOR_POLICY: &str = "strimzi-operator-ingress";
/// The stardelt operator's own metrics policy.
pub const OPERATOR_METRICS_POLICY: &str = "stardelt-operator-ingress";
/// barman-cloud CNPG plugin policy.
pub const BARMAN_CLOUD_POLICY: &str = "barman-cloud-ingress";

/// The CNPG operator's webhook port.
pub const CNPG_OPERATOR_WEBHOOK_PORT: i32 = 9443;
/// The CNPG operator's metrics port.
pub const CNPG_OPERATOR_METRICS_PORT: i32 = 8080;
/// External Secrets' webhook port.
pub const EXTERNAL_SECRETS_WEBHOOK_PORT: i32 = 10250;
/// External Secrets' metrics port.
pub const EXTERNAL_SECRETS_METRICS_PORT: i32 = 8080;
/// External Secrets' ready endpoint port.
pub const EXTERNAL_SECRETS_READY_PORT: i32 = 8081;
/// The Spark Operator's webhook port.
pub const SPARK_OPERATOR_WEBHOOK_PORT: i32 = 9443;
/// The Spark Operator's metrics port.
pub const SPARK_OPERATOR_METRICS_PORT: i32 = 8080;
/// Strimzi's metrics port.
pub const STRIMZI_OPERATOR_METRICS_PORT: i32 = 8080;
/// The stardelt operator's metrics port.
pub const OPERATOR_METRICS_PORT: i32 = 8082;
/// barman-cloud's gRPC plugin server port.
pub const BARMAN_CLOUD_GRPC_PORT: i32 = 9090;

fn control_plane_policy(
    name: &str,
    namespace: &str,
    selector: &[(&str, &str)],
    ingress: Vec<NetworkPolicyIngressRule>,
) -> NetworkPolicy {
    let mut metadata = meta(name, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from_iter(
                    selector
                        .iter()
                        .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
                )),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(ingress),
            egress: None,
        }),
    }
}

/// A webhook rule with no `from`: the kube-apiserver calls from a node address no peer
/// selector can name reliably across CNIs, so the port is the restriction (the same
/// reasoning as Keycloak's 8080).
fn port_only_rule(number: i32) -> NetworkPolicyIngressRule {
    NetworkPolicyIngressRule {
        from: None,
        ports: Some(vec![port(number)]),
    }
}

/// A rule admitting a Prometheus-labelled scraper in any namespace on `ports`.
fn prometheus_rule(ports: &[i32]) -> NetworkPolicyIngressRule {
    NetworkPolicyIngressRule {
        from: Some(vec![peer_any_namespace(&[(
            "app.kubernetes.io/name",
            "prometheus",
        )])]),
        ports: Some(ports.iter().copied().map(port).collect()),
    }
}

/// CNPG operator ingress: 9443 admits the kube-apiserver's webhook calls and 8080 the
/// Prometheus scraper.
pub fn cnpg_operator_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        CNPG_OPERATOR_POLICY,
        namespace,
        &[("app.kubernetes.io/name", "cloudnative-pg")],
        vec![
            port_only_rule(CNPG_OPERATOR_WEBHOOK_PORT),
            prometheus_rule(&[CNPG_OPERATOR_METRICS_PORT]),
        ],
    )
}

/// External Secrets ingress: the selector covers the controller, cert-controller and
/// webhook pods; 10250 admits the kube-apiserver's webhook calls and 8080/8081 the
/// Prometheus scraper.
pub fn external_secrets_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        EXTERNAL_SECRETS_POLICY,
        namespace,
        &[("app.kubernetes.io/instance", "external-secrets")],
        vec![
            port_only_rule(EXTERNAL_SECRETS_WEBHOOK_PORT),
            prometheus_rule(&[EXTERNAL_SECRETS_METRICS_PORT, EXTERNAL_SECRETS_READY_PORT]),
        ],
    )
}

/// Spark Operator ingress: 9443 admits the kube-apiserver's webhook calls and 8080 the
/// Prometheus scraper (controller metrics and webhook metrics/health).
pub fn spark_operator_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        SPARK_OPERATOR_POLICY,
        namespace,
        &[("app.kubernetes.io/instance", "spark-operator")],
        vec![
            port_only_rule(SPARK_OPERATOR_WEBHOOK_PORT),
            prometheus_rule(&[SPARK_OPERATOR_METRICS_PORT]),
        ],
    )
}

/// Strimzi ingress: 8080 admits the Prometheus scraper.
pub fn strimzi_operator_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        STRIMZI_OPERATOR_POLICY,
        namespace,
        &[
            ("name", "strimzi-cluster-operator"),
            ("strimzi.io/kind", "cluster-operator"),
        ],
        vec![prometheus_rule(&[STRIMZI_OPERATOR_METRICS_PORT])],
    )
}

/// The stardelt operator's own ingress: 8082 admits the Prometheus scraper.
pub fn operator_metrics_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        OPERATOR_METRICS_POLICY,
        namespace,
        &[("app", "stardelt-operator")],
        vec![prometheus_rule(&[OPERATOR_METRICS_PORT])],
    )
}

/// barman-cloud ingress: 9090 (the CNPG plugin gRPC server) admits the CNPG instance pods
/// and the CNPG operator in the same namespace. Port 8081 is only the kubelet probe and
/// needs no rule.
pub fn barman_cloud_ingress(namespace: &str) -> NetworkPolicy {
    control_plane_policy(
        BARMAN_CLOUD_POLICY,
        namespace,
        &[("app.kubernetes.io/name", "plugin-barman-cloud")],
        vec![NetworkPolicyIngressRule {
            from: Some(vec![
                peer(&[("app.kubernetes.io/managed-by", "cloudnative-pg")]),
                peer(&[("app.kubernetes.io/name", "cloudnative-pg")]),
            ]),
            ports: Some(vec![port(BARMAN_CLOUD_GRPC_PORT)]),
        }],
    )
}

/// The CNPG Postgres clusters' ingress policies (stardelt/stardelt#4147, slice 4 of
/// #3098): TCP 8000 (the instance manager) admits the CNPG operator and same-cluster peers,
/// 9187 (the Prometheus exporter) admits a Prometheus scraper in any namespace, and 5432
/// (Postgres) admits same-cluster peers and the cluster's owning callers only. Mirrors
/// stardelt-platform/manifests/cnpg-network-policy.yaml.
pub const CNPG_PG_PORT: i32 = 5432;
/// The CNPG instance manager's API port.
pub const CNPG_MANAGER_PORT: i32 = 8000;
/// The CNPG instance manager's Prometheus exporter port.
pub const CNPG_METRICS_PORT: i32 = 9187;
/// The CNPG operator's pod label (`app.kubernetes.io/name: cloudnative-pg`).
pub const CNPG_OPERATOR_LABEL: (&str, &str) = ("app.kubernetes.io/name", "cloudnative-pg");
/// The label every CNPG pod carries: the name of its `Cluster`.
pub const CNPG_CLUSTER_LABEL: &str = "cnpg.io/cluster";

/// The `<cluster>-ingress` policy for one CNPG Postgres cluster. `callers` are the pod
/// label sets in the same namespace admitted to Postgres 5432 besides the cluster's own
/// pods.
pub fn cnpg_ingress(cluster: &str, namespace: &str, callers: &[(&str, &str)]) -> NetworkPolicy {
    let mut metadata = meta(&format!("{cluster}-ingress"), namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    let mut postgres_from = vec![peer(&[(CNPG_CLUSTER_LABEL, cluster)])];
    postgres_from.extend(callers.iter().map(|labels| peer(&[*labels])));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    CNPG_CLUSTER_LABEL.to_string(),
                    cluster.to_string(),
                )])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer_any_namespace(&[CNPG_OPERATOR_LABEL]),
                        peer(&[(CNPG_CLUSTER_LABEL, cluster)]),
                    ]),
                    ports: Some(vec![port(CNPG_MANAGER_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(CNPG_METRICS_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(postgres_from),
                    ports: Some(vec![port(CNPG_PG_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// The catalog database's ingress policy.
pub fn lakekeeper_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress(
        "lakekeeper-pg",
        namespace,
        &[("app.kubernetes.io/name", "lakekeeper")],
    )
}

/// The permission store's database ingress policy.
pub fn openfga_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress(
        "openfga-pg",
        namespace,
        &[("app.kubernetes.io/name", "openfga")],
    )
}

/// Keycloak's database ingress policy.
pub fn keycloak_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress(
        "keycloak-pg",
        namespace,
        &[("app.kubernetes.io/name", "keycloak")],
    )
}

/// Nova's database ingress policy.
pub fn nova_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress("nova-pg", namespace, &[("app.kubernetes.io/name", "nova")])
}

/// Superset's database ingress policy: Superset's own pods, the group-roles CronJob and
/// the pg-dump CronJob.
pub fn superset_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress(
        "superset-pg",
        namespace,
        &[
            ("app.kubernetes.io/name", "superset"),
            ("app.kubernetes.io/name", "superset-group-roles"),
            ("app.kubernetes.io/name", "superset-pg-dump"),
        ],
    )
}

/// Airflow's database ingress policy: every `tier: airflow` pod, the group-roles CronJob
/// and the pg-dump CronJob.
pub fn airflow_pg_ingress(namespace: &str) -> NetworkPolicy {
    cnpg_ingress(
        "airflow-pg",
        namespace,
        &[
            ("tier", "airflow"),
            ("app.kubernetes.io/name", "airflow-group-roles"),
            ("app.kubernetes.io/name", "airflow-pg-dump"),
        ],
    )
}

/// SeaweedFS's own pods reach the filer, master and volume servers on every port; a pod
/// labelled `app.kubernetes.io/name: prometheus` in any namespace reads 9327 only.
/// The S3 gateway (8333) stays open: it checks an access key.
pub fn seaweedfs_internal(namespace: &str) -> NetworkPolicy {
    NetworkPolicy {
        metadata: meta(SEAWEEDFS_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "seaweedfs".to_string(),
                )])),
                match_expressions: Some(vec![LabelSelectorRequirement {
                    key: "app.kubernetes.io/component".to_string(),
                    operator: "In".to_string(),
                    values: Some(vec![
                        "master".to_string(),
                        "filer".to_string(),
                        "volume".to_string(),
                    ]),
                }]),
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                NetworkPolicyIngressRule {
                    from: Some(vec![peer(&[("app.kubernetes.io/name", "seaweedfs")])]),
                    ports: None,
                },
                // The customer's Prometheus (stardelt-operator#607): read-only metrics on 9327.
                // master/filer/volume answer Prometheus text there; the unsigned data ports
                // (8888, 9333, 8080) stay closed by the rule above.
                NetworkPolicyIngressRule {
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(9327)]),
                },
                // The chart's bucket hook (stardelt-platform#1244): `helm upgrade` runs it as a
                // post-upgrade hook — after this policy is live — and the operator installs the
                // chart with `s3.createBuckets` (`values/seaweedfs.yaml`), so every upgrade
                // creates the `lakehouse` and `backups` buckets through it. It waits on the
                // master's `/cluster/status` (9333) and the filer (8888), then `weed shell`
                // dials the master's gRPC port (19333) and the filer's (18888).
                // The Job controller labels the pod `job-name: <job>` and the chart's Job name is
                // the fixed `seaweedfs-bucket-hook` (`helm template … --version 4.25.1` renders
                // exactly that name). `job-name` is the pod's own label, so this admits any pod in
                // the namespace that claims it — still far narrower than
                // `app.kubernetes.io/instance: seaweedfs`, which would also admit the S3 gateway.
                NetworkPolicyIngressRule {
                    from: Some(vec![peer(&[("job-name", "seaweedfs-bucket-hook")])]),
                    ports: Some(vec![port(9333), port(8888), port(19333), port(18888)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// The S3 gateway's ingress policy (stardelt/stardelt#4148, slice 5 of #3098): 9327
/// admits Prometheus from any namespace; 8333 admits only the named platform callers,
/// the compute namespace's Spark/Stream pods, the public demo sandbox and the CNPG
/// restore proof. The gateway's 9101 stays closed.
pub fn seaweedfs_s3_ingress(namespace: &str) -> NetworkPolicy {
    let compute = crate::spark::compute_namespace(namespace);
    let mut metadata = meta(SEAWEEDFS_S3_POLICY, namespace);
    metadata.labels = Some(BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )]));
    NetworkPolicy {
        metadata,
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([
                    (
                        "app.kubernetes.io/name".to_string(),
                        "seaweedfs".to_string(),
                    ),
                    ("app.kubernetes.io/component".to_string(), "s3".to_string()),
                ])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![
                // Prometheus scrapes the gateway's /metrics endpoint on 9327.
                NetworkPolicyIngressRule {
                    from: Some(vec![peer_any_namespace(&[(
                        "app.kubernetes.io/name",
                        "prometheus",
                    )])]),
                    ports: Some(vec![port(SEAWEEDFS_S3_METRICS_PORT)]),
                },
                NetworkPolicyIngressRule {
                    from: Some(vec![
                        peer(&[
                            ("app.kubernetes.io/name", "lakekeeper"),
                            ("app.kubernetes.io/component", "catalog"),
                        ]),
                        peer(&[("app.kubernetes.io/name", "trino")]),
                        peer(&[("app.kubernetes.io/name", "nova")]),
                        peer(&[("tier", "airflow")]),
                        peer_label_in(
                            "app.kubernetes.io/name",
                            &[
                                "pipeline-notebook",
                                "pipeline-spark-pipeline",
                                "pipeline-python",
                                "pipeline-dbt",
                                "pipeline-delta-snapshot",
                                "pipeline-delta-copy",
                                "lakehouse-backup",
                                "offsite-backup",
                                "superset-pg-dump",
                                "airflow-pg-dump",
                                "s3-bucket-init",
                            ],
                        ),
                        peer(&[("app.kubernetes.io/managed-by", "cloudnative-pg")]),
                        peer(&[("app.kubernetes.io/name", "seaweedfs")]),
                        with_namespace(peer_key_exists("spark-role"), &compute),
                        with_namespace(peer(&[("stardelt.io/component", "stream")]), &compute),
                        with_namespace(
                            peer_key_exists("sparkoperator.k8s.io/connect-name"),
                            &compute,
                        ),
                        peer_in_namespace(
                            "stardelt-demo-spark",
                            &[("app.kubernetes.io/name", "spark-demo")],
                        ),
                        peer_in_namespace(
                            "stardelt-restore",
                            &[("app.kubernetes.io/managed-by", "cloudnative-pg")],
                        ),
                    ]),
                    ports: Some(vec![port(SEAWEEDFS_S3_PORT)]),
                },
            ]),
            egress: None,
        }),
    }
}

/// Egress from every task pod that runs a person's code — `notebook`, `spark-pipeline`, `python` and `dbt` (stardelt-platform#1100's
/// "Then" item 3): it runs a person's code, so it reaches the query engine, the S3 gateway, DNS,
/// the public internet and the platform IdP's own pods on 8080 for its token (#3103) — and no
/// other private port. Mirrors
/// stardelt-platform/manifests/pipeline-notebook-egress.yaml (measured there before the
/// ticket was written: without it, a pod with these labels reached nova-pg:5432 and
/// openfga-pg:5432).
pub const PIPELINE_NOTEBOOK_POLICY: &str = "pipeline-notebook-egress";
/// The label the pipeline loader puts on every notebook task pod.
pub const PIPELINE_NOTEBOOK_LABEL: &str = "pipeline-notebook";
/// The label the pipeline loader puts on a `spark-pipeline` task pod (#80 S2c-2).
pub const PIPELINE_SPARK_PIPELINE_LABEL: &str = "pipeline-spark-pipeline";
/// The label the pipeline loader puts on a `python` task pod (`PythonPodOperator`, #14).
pub const PIPELINE_PYTHON_LABEL: &str = "pipeline-python";
/// The label the pipeline loader puts on a `dbt` task pod (`DbtPodOperator`, #11, #1894).
pub const PIPELINE_DBT_LABEL: &str = "pipeline-dbt";

pub fn pipeline_notebook_egress(namespace: &str, idp_cidrs: &[String]) -> NetworkPolicy {
    // The compute namespace (stardelt/stardelt#1112 slice 2): the group Spark Connect
    // servers move there, so the task may reach connect pods in both namespaces.
    let compute = crate::spark::compute_namespace(namespace);
    let mut policy = NetworkPolicy {
        metadata: meta(PIPELINE_NOTEBOOK_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_expressions: Some(vec![LabelSelectorRequirement {
                    key: "app.kubernetes.io/name".to_string(),
                    operator: "In".to_string(),
                    values: Some(vec![
                        PIPELINE_NOTEBOOK_LABEL.to_string(),
                        PIPELINE_SPARK_PIPELINE_LABEL.to_string(),
                        PIPELINE_PYTHON_LABEL.to_string(),
                        PIPELINE_DBT_LABEL.to_string(),
                    ]),
                }]),
                match_labels: None,
            }),
            policy_types: Some(vec!["Egress".to_string()]),
            ingress: None,
            egress: Some(vec![
                // DNS: the cluster resolver in kube-system, or a private-range resolver IP.
                NetworkPolicyEgressRule {
                    to: Some(vec![
                        NetworkPolicyPeer {
                            namespace_selector: Some(LabelSelector {
                                match_labels: Some(BTreeMap::from([(
                                    "kubernetes.io/metadata.name".to_string(),
                                    "kube-system".to_string(),
                                )])),
                                match_expressions: None,
                            }),
                            ..NetworkPolicyPeer::default()
                        },
                        NetworkPolicyPeer {
                            ip_block: Some(IPBlock {
                                cidr: "10.0.0.0/8".to_string(),
                                except: None,
                            }),
                            ..NetworkPolicyPeer::default()
                        },
                        NetworkPolicyPeer {
                            ip_block: Some(IPBlock {
                                cidr: "172.16.0.0/12".to_string(),
                                except: None,
                            }),
                            ..NetworkPolicyPeer::default()
                        },
                        NetworkPolicyPeer {
                            ip_block: Some(IPBlock {
                                cidr: "192.168.0.0/16".to_string(),
                                except: None,
                            }),
                            ..NetworkPolicyPeer::default()
                        },
                    ]),
                    ports: Some(vec![port(53), port_udp(53)]),
                },
                // The query engine (PIPELINE_TRINO_URL is the in-cluster https endpoint).
                NetworkPolicyEgressRule {
                    to: Some(vec![peer(&[
                        ("app.kubernetes.io/name", "trino"),
                        ("app.kubernetes.io/component", "coordinator"),
                    ])]),
                    ports: Some(vec![port(8443)]),
                },
                // The S3 gateway: the presigned GET and PUT of the notebook.
                NetworkPolicyEgressRule {
                    to: Some(vec![peer(&[
                        ("app.kubernetes.io/name", "seaweedfs"),
                        ("app.kubernetes.io/component", "s3"),
                    ])]),
                    ports: Some(vec![port(8333)]),
                },
                // A group's Spark Connect server (a SparkCluster): its own ingress admits only the
                // owner group's pods (stardelt-platform#1425). The servers move to the compute
                // namespace (stardelt/stardelt#1112 slice 2), so the rule reaches connect pods
                // in both namespaces; the shape of the second peer mirrors the first.
                NetworkPolicyEgressRule {
                    to: Some(vec![
                        NetworkPolicyPeer {
                            pod_selector: Some(LabelSelector {
                                match_expressions: Some(vec![LabelSelectorRequirement {
                                    key: CONNECT_POD_LABEL.to_string(),
                                    operator: "Exists".to_string(),
                                    values: None,
                                }]),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                        with_namespace(
                            NetworkPolicyPeer {
                                pod_selector: Some(LabelSelector {
                                    match_expressions: Some(vec![LabelSelectorRequirement {
                                        key: CONNECT_POD_LABEL.to_string(),
                                        operator: "Exists".to_string(),
                                        values: None,
                                    }]),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            },
                            &compute,
                        ),
                    ]),
                    ports: Some(vec![port(15002)]),
                },
                // The public internet, never a private range and never the metadata address.
                NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        ip_block: Some(IPBlock {
                            cidr: "0.0.0.0/0".to_string(),
                            except: Some(vec![
                                "10.0.0.0/8".to_string(),
                                "172.16.0.0/12".to_string(),
                                "192.168.0.0/16".to_string(),
                                "169.254.169.254/32".to_string(),
                            ]),
                        }),
                        ..NetworkPolicyPeer::default()
                    }]),
                    ports: None,
                },
                // The platform IdP's token endpoint (`tokenEndpointInCluster`): Keycloak's own
                // pods on 8080 in this namespace. A task mints its token there, never through a
                // private address on 443 (#3103).
                NetworkPolicyEgressRule {
                    to: Some(vec![peer(&[("app.kubernetes.io/name", "keycloak")])]),
                    ports: Some(vec![port(8080)]),
                },
            ]),
        }),
    };
    // An external IdP on a private address (`identity.tokenEndpointCidrs`): HTTPS to exactly
    // those ranges, appended last so no rule above moves.
    if !idp_cidrs.is_empty()
        && let Some(egress) = policy.spec.as_mut().and_then(|s| s.egress.as_mut())
    {
        egress.push(NetworkPolicyEgressRule {
            to: Some(
                idp_cidrs
                    .iter()
                    .map(|cidr| NetworkPolicyPeer {
                        ip_block: Some(IPBlock {
                            cidr: cidr.clone(),
                            except: None,
                        }),
                        ..NetworkPolicyPeer::default()
                    })
                    .collect(),
            ),
            ports: Some(vec![port(443)]),
        });
    }
    policy
}

/// The compute namespace's default policy (#1112 slice 8): every Spark driver and executor
/// runs a group's or pipeline's own code, so it reaches only DNS, its own namespace,
/// Lakekeeper, Keycloak, SeaweedFS S3, the Kafka brokers, the Kubernetes API and the
/// public internet. Mirrors `manifests/spark-compute-network-policy.yaml`.
pub const COMPUTE_DEFAULT_POLICY: &str = "compute-default";

pub fn compute_default(platform: &str, kubernetes_api: &[(String, i32)]) -> NetworkPolicy {
    let same_namespace = NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::new()),
            match_expressions: None,
        }),
        ..NetworkPolicyPeer::default()
    };
    NetworkPolicy {
        metadata: meta(
            COMPUTE_DEFAULT_POLICY,
            &crate::spark::compute_namespace(platform),
        ),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::new()),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string(), "Egress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![same_namespace.clone()]),
                ports: None,
            }]),
            egress: Some({
                let mut rules = vec![
                    // DNS: the cluster resolver in kube-system and the private ranges it may sit in.
                    NetworkPolicyEgressRule {
                        to: Some(vec![
                            NetworkPolicyPeer {
                                namespace_selector: Some(LabelSelector {
                                    match_labels: Some(BTreeMap::from([(
                                        "kubernetes.io/metadata.name".to_string(),
                                        "kube-system".to_string(),
                                    )])),
                                    match_expressions: None,
                                }),
                                ..NetworkPolicyPeer::default()
                            },
                            NetworkPolicyPeer {
                                ip_block: Some(IPBlock {
                                    cidr: "10.0.0.0/8".to_string(),
                                    except: None,
                                }),
                                ..NetworkPolicyPeer::default()
                            },
                            NetworkPolicyPeer {
                                ip_block: Some(IPBlock {
                                    cidr: "172.16.0.0/12".to_string(),
                                    except: None,
                                }),
                                ..NetworkPolicyPeer::default()
                            },
                            NetworkPolicyPeer {
                                ip_block: Some(IPBlock {
                                    cidr: "192.168.0.0/16".to_string(),
                                    except: None,
                                }),
                                ..NetworkPolicyPeer::default()
                            },
                        ]),
                        ports: Some(vec![port(53), port_udp(53)]),
                    },
                    // Same namespace: driver and executor traffic.
                    NetworkPolicyEgressRule {
                        to: Some(vec![same_namespace]),
                        ports: None,
                    },
                    // Lakekeeper.
                    NetworkPolicyEgressRule {
                        to: Some(vec![peer_in_namespace(
                            platform,
                            &[("app.kubernetes.io/name", "lakekeeper")],
                        )]),
                        ports: Some(vec![port(8181)]),
                    },
                    // Keycloak.
                    NetworkPolicyEgressRule {
                        to: Some(vec![peer_in_namespace(
                            platform,
                            &[("app.kubernetes.io/name", "keycloak")],
                        )]),
                        ports: Some(vec![port(8080)]),
                    },
                    // SeaweedFS S3.
                    NetworkPolicyEgressRule {
                        to: Some(vec![peer_in_namespace(
                            platform,
                            &[
                                ("app.kubernetes.io/name", "seaweedfs"),
                                ("app.kubernetes.io/component", "s3"),
                            ],
                        )]),
                        ports: Some(vec![port(8333)]),
                    },
                    // Kafka brokers.
                    NetworkPolicyEgressRule {
                        to: Some(vec![peer_in_namespace(
                            platform,
                            &[("app.kubernetes.io/name", "kafka")],
                        )]),
                        ports: Some(vec![port(9092)]),
                    },
                ];
                // The Kubernetes API: the `kubernetes` Service's ClusterIP and every
                // `default/kubernetes` Endpoints address (k3s DNATs the ClusterIP to the
                // node's apiserver endpoint before the policy chain).
                rules.extend(kubernetes_api.iter().map(|(address, api_port)| {
                    NetworkPolicyEgressRule {
                        to: Some(vec![NetworkPolicyPeer {
                            ip_block: Some(IPBlock {
                                cidr: format!("{address}/32"),
                                except: None,
                            }),
                            ..NetworkPolicyPeer::default()
                        }]),
                        ports: Some(vec![port(*api_port)]),
                    }
                }));
                // The public internet, never a private range and never the metadata address.
                rules.push(NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        ip_block: Some(IPBlock {
                            cidr: "0.0.0.0/0".to_string(),
                            except: Some(
                                [
                                    "10.0.0.0/8",
                                    "172.16.0.0/12",
                                    "192.168.0.0/16",
                                    "169.254.0.0/16",
                                ]
                                .map(String::from)
                                .to_vec(),
                            ),
                        }),
                        ..NetworkPolicyPeer::default()
                    }]),
                    ports: None,
                });
                rules
            }),
        }),
    }
}

/// The public internet for **members'** notebook pods (stardelt-platform#1101). A
/// public-demo visitor's pod carries `stardelt.io/group.visitors=true` and is not selected,
/// so it reaches no public address; members' pods are selected and keep the egress the
/// chart's `nonPrivateIPs` default used to grant everyone. NetworkPolicies only add rights,
/// so the chart's default is off in `values/jupyterhub.yaml`. Mirrors
/// stardelt-platform/manifests/notebook-public-egress.yaml.
pub const NOTEBOOK_PUBLIC_EGRESS_POLICY: &str = "notebook-public-egress";

pub fn notebook_public_egress(namespace: &str) -> NetworkPolicy {
    NetworkPolicy {
        metadata: meta(NOTEBOOK_PUBLIC_EGRESS_POLICY, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    "component".to_string(),
                    "singleuser-server".to_string(),
                )])),
                // Visitors are excluded: only a member's pod carries no visitors label.
                match_expressions: Some(vec![LabelSelectorRequirement {
                    key: "stardelt.io/group.visitors".to_string(),
                    operator: "DoesNotExist".to_string(),
                    values: None,
                }]),
            }),
            policy_types: Some(vec!["Egress".to_string()]),
            ingress: None,
            egress: Some(vec![NetworkPolicyEgressRule {
                to: Some(vec![NetworkPolicyPeer {
                    ip_block: Some(IPBlock {
                        cidr: "0.0.0.0/0".to_string(),
                        except: Some(vec![
                            "10.0.0.0/8".to_string(),
                            "172.16.0.0/12".to_string(),
                            "192.168.0.0/16".to_string(),
                            "169.254.0.0/16".to_string(),
                            "100.64.0.0/10".to_string(),
                        ]),
                    }),
                    ..NetworkPolicyPeer::default()
                }]),
                ports: None,
            }]),
        }),
    }
}

#[cfg(test)]
#[path = "network_policy_tests.rs"]
mod tests;
