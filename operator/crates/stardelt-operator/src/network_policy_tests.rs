use super::*;

#[test]
fn the_policy_admits_the_nine_catalog_callers_on_8181() {
    let policy = lakekeeper_ingress("data");
    let spec = policy.spec.as_ref().unwrap();
    // pod selector
    let pod_sel = spec.pod_selector.as_ref().unwrap();
    let labels = pod_sel.match_labels.as_ref().unwrap();
    let mut v: Vec<(String, String)> = labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    v.sort();
    assert_eq!(
        v,
        vec![
            (
                "app.kubernetes.io/component".to_string(),
                "catalog".to_string()
            ),
            (
                "app.kubernetes.io/name".to_string(),
                "lakekeeper".to_string()
            ),
        ]
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    let ingress = spec.ingress.as_ref().unwrap();
    let expected_port_8181 = NetworkPolicyPort {
        port: Some(IntOrString::Int(8181)),
        end_port: None,
        protocol: Some("TCP".into()),
    };
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![expected_port_8181]
    );
    // ten peers: the eight same-namespace callers plus the two compute-namespace
    // driver peers (stardelt/stardelt#1112 slice 2; the shared Spark Connect server's
    // peer went with #1829)
    let from = ingress[0].from.as_ref().unwrap();
    assert_eq!(from.len(), 10, "{from:?}");
    assert!(
        from.iter().any(|p| p
            .pod_selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref())
            .map(|l| l.get("stardelt.io/component") == Some(&"stream".to_string()))
            .unwrap_or(false)),
        "the StreamApp driver's peer is missing: {from:?}"
    );
    assert!(
        from.iter().any(|p| p
            .pod_selector
            .as_ref()
            .and_then(|s| s.match_expressions.as_ref())
            .map(|e| e
                .iter()
                .any(|r| r.key == CONNECT_POD_LABEL && r.operator == "Exists"))
            .unwrap_or(false)),
        "a group SparkCluster driver's peer is missing: {from:?}"
    );
    assert!(
        from.iter().any(|p| p
            .namespace_selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref())
            .map(|l| l.get("kubernetes.io/metadata.name")
                == Some(&"stardelt-demo-spark".to_string()))
            .unwrap_or(false)),
        "the demo sandbox's peer is missing: {from:?}"
    );
    // ... rest of test continues - let us just append new test at end
}

#[test]
fn lakekeeper_ingress_admits_the_drivers_from_the_compute_namespace() {
    let policy = lakekeeper_ingress("stardelt");
    let from = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .unwrap();
    let compute_peers: Vec<_> = from
        .iter()
        .filter(|p| {
            p.namespace_selector
                .as_ref()
                .and_then(|s| s.match_labels.as_ref())
                .map(|l| {
                    l.get("kubernetes.io/metadata.name") == Some(&"stardelt-compute".to_string())
                })
                .unwrap_or(false)
        })
        .collect();
    // Exactly the two driver peers, built from `spark::compute_namespace`, not a literal.
    assert_eq!(compute_peers.len(), 2, "{from:?}");
    assert!(
        compute_peers.iter().any(|p| p
            .pod_selector
            .as_ref()
            .and_then(|s| s.match_expressions.as_ref())
            .map(|e| e
                .iter()
                .any(|r| r.key == CONNECT_POD_LABEL && r.operator == "Exists"))
            .unwrap_or(false)),
        "the compute-namespace connect peer is missing: {from:?}"
    );
    assert!(
        compute_peers.iter().any(|p| p
            .pod_selector
            .as_ref()
            .and_then(|s| s.match_labels.as_ref())
            .map(|l| l.get("stardelt.io/component") == Some(&"stream".to_string()))
            .unwrap_or(false)),
        "the compute-namespace stream peer is missing: {from:?}"
    );
    // The compute name follows the platform one.
    let other = lakekeeper_ingress("tenant");
    assert!(
        other.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
            .from
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| {
                p.namespace_selector
                    .as_ref()
                    .and_then(|s| s.match_labels.as_ref())
                    .map(|l| {
                        l.get("kubernetes.io/metadata.name") == Some(&"tenant-compute".to_string())
                    })
                    .unwrap_or(false)
            }),
        "the compute peer must derive from the namespace argument"
    );
}

#[test]
fn openfga_policy_selects_openfga_pods() {
    let policy = openfga_ingress("data");
    let spec = policy.spec.as_ref().unwrap();
    let pod_sel = spec.pod_selector.as_ref().unwrap();
    let labels = pod_sel.match_labels.as_ref().unwrap();
    assert_eq!(labels.get("app.kubernetes.io/name").unwrap(), "openfga");
    assert_eq!(labels.len(), 1);
}

#[test]
fn openfga_policy_admits_lakekeeper_on_8080_and_8081() {
    let policy = openfga_ingress("data");
    let spec = policy.spec.as_ref().unwrap();
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 2);
    let rule = &ingress[0];
    let peers = rule.from.as_ref().unwrap();
    assert_eq!(peers.len(), 2);
    // First peer
    let p1 = &peers[0];
    assert!(p1.namespace_selector.is_none());
    assert!(p1.ip_block.is_none());
    let p1_labels = p1
        .pod_selector
        .as_ref()
        .unwrap()
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(
        p1_labels.get("app.kubernetes.io/name").unwrap(),
        "lakekeeper"
    );
    assert_eq!(
        p1_labels.get("app.kubernetes.io/component").unwrap(),
        "catalog"
    );
    // Second peer
    let p2 = &peers[1];
    assert!(p2.namespace_selector.is_none());
    assert!(p2.ip_block.is_none());
    let p2_labels = p2
        .pod_selector
        .as_ref()
        .unwrap()
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(
        p2_labels.get("app.kubernetes.io/name").unwrap(),
        "lakekeeper"
    );
    assert_eq!(
        p2_labels.get("app.kubernetes.io/component").unwrap(),
        "db-migration"
    );
    let ports = rule.ports.as_ref().unwrap();
    assert_eq!(ports.len(), 2);
    let mut ports_sorted: Vec<i32> = ports
        .iter()
        .map(|p| match &p.port {
            Some(IntOrString::Int(n)) => *n,
            _ => panic!("expected int port"),
        })
        .collect();
    ports_sorted.sort();
    assert_eq!(ports_sorted, vec![8080, 8081]);
    for p in ports {
        assert_eq!(p.protocol.as_ref().unwrap(), "TCP");
    }
}

#[test]
fn keycloak_ingress_keeps_sign_in_open_and_gates_the_management_port() {
    let policy = keycloak_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some("keycloak-ingress"));
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([("app.kubernetes.io/name".to_string(), "keycloak".to_string())])
    );
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 2);
    // Rule 1: every source (no `from`) on the sign-in port only.
    assert!(ingress[0].from.is_none());
    assert_eq!(
        ingress[0].ports.as_ref().unwrap()[0].port,
        Some(IntOrString::Int(8080))
    );
    // Rule 2: the scraper label from any namespace, on the management port only.
    let peer = &ingress[1].from.as_ref().unwrap()[0];
    assert_eq!(
        peer.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "prometheus".to_string()
        )])
    );
    assert!(peer.namespace_selector.is_some());
    assert_eq!(
        ingress[1].ports.as_ref().unwrap()[0].port,
        Some(IntOrString::Int(9000))
    );
    assert_eq!(ingress[1].ports.as_ref().unwrap().len(), 1);
}

#[test]
fn nova_ingress_admits_only_the_ingress_controller_notebooks_and_agent_pods_on_8080() {
    let policy = nova_ingress("data", "traefik");
    assert_eq!(policy.metadata.name.as_deref(), Some(NOVA_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 2, "{ingress:?}");

    let public = &ingress[0];
    assert_eq!(public.ports.as_ref().unwrap(), &vec![port(NOVA_HTTP_PORT)]);
    let peers = public.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 3, "{peers:?}");
    let controller = &peers[0];
    assert!(controller.pod_selector.is_none());
    assert!(controller.ip_block.is_none());
    assert_eq!(
        controller
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "traefik".to_string()
        )])
    );
    let notebook = &peers[1];
    assert!(notebook.namespace_selector.is_none());
    assert!(notebook.ip_block.is_none());
    assert_eq!(
        owner_labels(notebook),
        BTreeMap::from([("component".to_string(), "singleuser-server".to_string())])
    );
    let agent = &peers[2];
    assert!(agent.namespace_selector.is_none());
    assert!(agent.ip_block.is_none());
    let expressions = agent
        .pod_selector
        .as_ref()
        .unwrap()
        .match_expressions
        .as_ref()
        .expect("agent pod label exists");
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, "stardelt.io/agent-pod");
    assert_eq!(expressions[0].operator, "Exists");
}

#[test]
fn nova_ingress_admits_only_trino_and_the_scraper_on_8081() {
    let policy = nova_ingress("data", "ingress-nginx");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    let internal = &ingress[1];
    assert_eq!(
        internal.ports.as_ref().unwrap(),
        &vec![port(NOVA_INTERNAL_PORT)]
    );
    let peers = internal.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 2, "{peers:?}");
    let trino = &peers[0];
    assert!(trino.namespace_selector.is_none());
    assert!(trino.ip_block.is_none());
    assert_eq!(
        owner_labels(trino),
        BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "trino".to_string()),
            (
                "app.kubernetes.io/component".to_string(),
                "coordinator".to_string()
            ),
        ])
    );
    let scraper = &peers[1];
    let namespace = scraper.namespace_selector.as_ref().expect("any namespace");
    assert!(namespace.match_labels.is_none());
    assert!(namespace.match_expressions.is_none());
    assert_eq!(
        owner_labels(scraper),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "prometheus".to_string()
        )])
    );
}

#[test]
fn nova_ingress_carries_the_controller_namespace_argument() {
    let policy = nova_ingress("data", "proxy-system");
    let peers = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .unwrap();
    assert_eq!(
        peers[0]
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap()
            .get("kubernetes.io/metadata.name")
            .map(String::as_str),
        Some("proxy-system")
    );
}

#[test]
fn trino_coordinator_ingress_admits_only_the_named_callers_on_8080_and_8443() {
    let policy = trino_coordinator_ingress("data", "traefik");
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(TRINO_COORDINATOR_POLICY)
    );
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "trino".to_string()),
            (
                "app.kubernetes.io/component".to_string(),
                "coordinator".to_string()
            ),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 2, "{ingress:?}");

    let http = &ingress[0];
    assert_eq!(http.ports.as_ref().unwrap(), &vec![port(TRINO_HTTP_PORT)]);
    let peers = http.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 4, "{peers:?}");
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "trino".to_string())])
    );
    let controller = &peers[1];
    assert!(controller.pod_selector.is_none());
    assert!(controller.ip_block.is_none());
    assert_eq!(
        controller
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "traefik".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[2]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[3]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "superset".to_string())])
    );

    let https = &ingress[1];
    assert_eq!(https.ports.as_ref().unwrap(), &vec![port(TRINO_HTTPS_PORT)]);
    let peers = https.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 6, "{peers:?}");
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([("component".to_string(), "singleuser-server".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[2]),
        BTreeMap::from([
            ("release".to_string(), "airflow".to_string()),
            ("component".to_string(), "worker".to_string()),
        ])
    );
    let pipeline = &peers[3];
    assert!(pipeline.namespace_selector.is_none());
    assert!(pipeline.ip_block.is_none());
    let selector = pipeline.pod_selector.as_ref().expect("pipeline selector");
    assert!(selector.match_labels.is_none());
    let expressions = selector.match_expressions.as_ref().expect("In values");
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, "app.kubernetes.io/name");
    assert_eq!(expressions[0].operator, "In");
    assert_eq!(
        expressions[0].values.as_ref().unwrap(),
        &vec![
            "pipeline-notebook".to_string(),
            "pipeline-spark-pipeline".to_string(),
            "pipeline-python".to_string(),
            "pipeline-dbt".to_string(),
        ]
    );
    assert_eq!(
        owner_labels(&peers[4]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "demo-reset".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[5]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "superset".to_string())])
    );
}

#[test]
fn trino_coordinator_ingress_carries_the_controller_namespace_argument() {
    let policy = trino_coordinator_ingress("data", "proxy-system");
    let peers = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .unwrap();
    assert_eq!(
        peers[1]
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap()
            .get("kubernetes.io/metadata.name")
            .map(String::as_str),
        Some("proxy-system")
    );
}

#[test]
fn trino_worker_ingress_admits_only_trino_pods_on_8080() {
    let policy = trino_worker_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some(TRINO_WORKER_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "trino".to_string()),
            (
                "app.kubernetes.io/component".to_string(),
                "worker".to_string()
            ),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 1, "{ingress:?}");
    let rule = &ingress[0];
    assert_eq!(rule.ports.as_ref().unwrap(), &vec![port(TRINO_HTTP_PORT)]);
    let peers = rule.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 1, "{peers:?}");
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "trino".to_string())])
    );
}

#[test]
fn superset_ingress_admits_only_the_controller_and_nova_on_8088() {
    let policy = superset_ingress("data", "traefik");
    assert_eq!(policy.metadata.name.as_deref(), Some(SUPERSET_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "superset".to_string()),
            ("app.kubernetes.io/component".to_string(), "web".to_string()),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 1, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port(SUPERSET_HTTP_PORT)]
    );
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 2, "{peers:?}");
    let controller = &peers[0];
    assert!(controller.pod_selector.is_none());
    assert!(controller.ip_block.is_none());
    assert_eq!(
        controller
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "traefik".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
}

#[test]
fn superset_ingress_carries_the_controller_namespace_argument() {
    let policy = superset_ingress("data", "proxy-system");
    let peers = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .unwrap();
    assert_eq!(
        peers[0]
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap()
            .get("kubernetes.io/metadata.name")
            .map(String::as_str),
        Some("proxy-system")
    );
}

#[test]
fn superset_redis_ingress_admits_only_superset_pods_on_6379() {
    let policy = superset_redis_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some(SUPERSET_REDIS_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "redis".to_string()),
            (
                "app.kubernetes.io/instance".to_string(),
                "superset".to_string()
            ),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 1, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port(SUPERSET_REDIS_PORT)]
    );
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 3, "{peers:?}");
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "superset".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "superset-group-roles".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[2]),
        BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "redis".to_string()),
            (
                "app.kubernetes.io/instance".to_string(),
                "superset".to_string()
            ),
        ])
    );
}

#[test]
fn airflow_api_server_ingress_admits_only_the_controller_nova_and_airflow_on_8080() {
    let policy = airflow_api_server_ingress("data", "traefik");
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(AIRFLOW_API_SERVER_POLICY)
    );
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("tier".to_string(), "airflow".to_string()),
            ("component".to_string(), "api-server".to_string()),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 1, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port(AIRFLOW_API_SERVER_PORT)]
    );
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 3, "{peers:?}");
    let controller = &peers[0];
    assert!(controller.pod_selector.is_none());
    assert_eq!(
        controller
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "traefik".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[2]),
        BTreeMap::from([("tier".to_string(), "airflow".to_string())])
    );
    assert!(peers[2].namespace_selector.is_none());
}

#[test]
fn airflow_statsd_ingress_uses_udp_9125_and_tcp_9102_from_prometheus() {
    let policy = airflow_statsd_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some(AIRFLOW_STATSD_POLICY));
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("tier".to_string(), "airflow".to_string()),
            ("component".to_string(), "statsd".to_string()),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 2, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port_udp(AIRFLOW_STATSD_INGEST_PORT)]
    );
    assert_ne!(AIRFLOW_STATSD_INGEST_PORT, 8125);
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 1);
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("tier".to_string(), "airflow".to_string())])
    );
    assert_eq!(
        ingress[1].ports.as_ref().unwrap(),
        &vec![port(AIRFLOW_STATSD_SCRAPE_PORT)]
    );
    let scraper = &ingress[1].from.as_ref().expect("peers")[0];
    assert!(scraper.namespace_selector.is_some());
    assert!(
        scraper
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .is_none()
    );
    assert_eq!(
        owner_labels(scraper),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "prometheus".to_string()
        )])
    );
}

#[test]
fn airflow_triggerer_ingress_admits_only_the_api_server_on_8794() {
    let policy = airflow_triggerer_ingress("data");
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(AIRFLOW_TRIGGERER_POLICY)
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("tier".to_string(), "airflow".to_string()),
            ("component".to_string(), "triggerer".to_string()),
        ])
    );
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 1, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port(AIRFLOW_TRIGGERER_PORT)]
    );
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 1);
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([
            ("tier".to_string(), "airflow".to_string()),
            ("component".to_string(), "api-server".to_string()),
        ])
    );
    assert!(peers[0].namespace_selector.is_none());
}

#[test]
fn cnpg_ingress_policies_admit_the_operator_prometheus_peers_and_owning_callers() {
    type CnpgCase = (
        &'static str,
        NetworkPolicy,
        Vec<(&'static str, &'static str)>,
    );
    let cases: [CnpgCase; 6] = [
        (
            "lakekeeper-pg",
            lakekeeper_pg_ingress("data"),
            vec![("app.kubernetes.io/name", "lakekeeper")],
        ),
        (
            "openfga-pg",
            openfga_pg_ingress("data"),
            vec![("app.kubernetes.io/name", "openfga")],
        ),
        (
            "keycloak-pg",
            keycloak_pg_ingress("data"),
            vec![("app.kubernetes.io/name", "keycloak")],
        ),
        (
            "nova-pg",
            nova_pg_ingress("data"),
            vec![("app.kubernetes.io/name", "nova")],
        ),
        (
            "superset-pg",
            superset_pg_ingress("data"),
            vec![
                ("app.kubernetes.io/name", "superset"),
                ("app.kubernetes.io/name", "superset-group-roles"),
                ("app.kubernetes.io/name", "superset-pg-dump"),
            ],
        ),
        (
            "airflow-pg",
            airflow_pg_ingress("data"),
            vec![
                ("tier", "airflow"),
                ("app.kubernetes.io/name", "airflow-group-roles"),
                ("app.kubernetes.io/name", "airflow-pg-dump"),
            ],
        ),
    ];
    for (cluster, policy, callers) in cases {
        let expected_name = format!("{cluster}-ingress");
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some(expected_name.as_str()),
            "{cluster}"
        );
        assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
        assert_eq!(
            policy
                .metadata
                .labels
                .as_ref()
                .unwrap()
                .get("app.kubernetes.io/part-of")
                .map(String::as_str),
            Some("stardelt")
        );
        let spec = policy.spec.as_ref().expect("spec");
        assert_eq!(
            spec.pod_selector
                .as_ref()
                .unwrap()
                .match_labels
                .as_ref()
                .unwrap(),
            &BTreeMap::from([("cnpg.io/cluster".to_string(), cluster.to_string())]),
            "{cluster}"
        );
        assert_eq!(
            spec.policy_types.as_ref().unwrap(),
            &vec!["Ingress".to_string()]
        );
        assert!(spec.egress.is_none());
        let ingress = spec.ingress.as_ref().expect("rules");
        assert_eq!(ingress.len(), 3, "{cluster}");

        // 8000: CNPG operator in any namespace and same-cluster peers.
        assert_eq!(
            ingress[0].ports.as_ref().unwrap(),
            &vec![port(CNPG_MANAGER_PORT)]
        );
        let operator_peers = ingress[0].from.as_ref().expect("peers");
        assert_eq!(operator_peers.len(), 2, "{cluster}");
        let operator = &operator_peers[0];
        assert!(
            operator
                .namespace_selector
                .as_ref()
                .is_some_and(|s| s.match_labels.is_none() && s.match_expressions.is_none())
        );
        assert_eq!(
            owner_labels(operator),
            BTreeMap::from([(
                "app.kubernetes.io/name".to_string(),
                "cloudnative-pg".to_string()
            )])
        );
        assert_eq!(
            owner_labels(&operator_peers[1]),
            BTreeMap::from([("cnpg.io/cluster".to_string(), cluster.to_string())])
        );
        assert!(operator_peers[1].namespace_selector.is_none());

        // 9187: Prometheus in any namespace.
        assert_eq!(
            ingress[1].ports.as_ref().unwrap(),
            &vec![port(CNPG_METRICS_PORT)]
        );
        let scraper = &ingress[1].from.as_ref().expect("peers")[0];
        assert!(
            scraper
                .namespace_selector
                .as_ref()
                .is_some_and(|s| s.match_labels.is_none() && s.match_expressions.is_none())
        );
        assert_eq!(
            owner_labels(scraper),
            BTreeMap::from([(
                "app.kubernetes.io/name".to_string(),
                "prometheus".to_string()
            )])
        );

        // 5432: same-cluster peers and the owning callers.
        assert_eq!(
            ingress[2].ports.as_ref().unwrap(),
            &vec![port(CNPG_PG_PORT)]
        );
        let postgres = ingress[2].from.as_ref().expect("peers");
        assert_eq!(postgres.len(), callers.len() + 1, "{cluster}");
        assert_eq!(
            owner_labels(&postgres[0]),
            BTreeMap::from([("cnpg.io/cluster".to_string(), cluster.to_string())])
        );
        let expected: Vec<BTreeMap<String, String>> = callers
            .iter()
            .map(|(k, v)| BTreeMap::from([((*k).to_string(), (*v).to_string())]))
            .collect();
        let actual: Vec<BTreeMap<String, String>> =
            postgres[1..].iter().map(owner_labels).collect();
        assert_eq!(actual, expected, "{cluster}");
        assert!(postgres.iter().all(|p| p.namespace_selector.is_none()));
    }
}

#[test]
fn openbao_ingress_admits_the_named_callers_on_8200_and_itself_on_8201() {
    let policy = openbao_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some(OPENBAO_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "openbao".to_string()),
            ("component".to_string(), "server".to_string()),
        ])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("rules");
    assert_eq!(ingress.len(), 2, "{ingress:?}");
    assert_eq!(
        ingress[0].ports.as_ref().unwrap(),
        &vec![port(OPENBAO_API_PORT)]
    );
    let peers = ingress[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 4, "{peers:?}");
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "external-secrets".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(&peers[2]),
        BTreeMap::from([("component".to_string(), "singleuser-server".to_string())])
    );
    let scraper = &peers[3];
    assert!(scraper.namespace_selector.is_some());
    assert!(
        scraper
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .is_none()
    );
    assert_eq!(
        owner_labels(scraper),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "prometheus".to_string()
        )])
    );
    assert_eq!(
        ingress[1].ports.as_ref().unwrap(),
        &vec![port(OPENBAO_CLUSTER_PORT)]
    );
    let cluster_peers = ingress[1].from.as_ref().expect("peers");
    assert_eq!(cluster_peers.len(), 1);
    assert_eq!(
        owner_labels(&cluster_peers[0]),
        BTreeMap::from([
            ("app.kubernetes.io/name".to_string(), "openbao".to_string()),
            ("component".to_string(), "server".to_string()),
        ])
    );
    assert!(
        !ingress.iter().any(|rule| rule
            .ports
            .as_ref()
            .unwrap()
            .iter()
            .any(|p| p.port == Some(IntOrString::Int(8202)))),
        "8202 must stay closed"
    );
}

#[test]
fn default_deny_ingress_selects_every_pod_and_admits_nothing() {
    let policy = default_deny_ingress("data");
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(DEFAULT_DENY_INGRESS_POLICY)
    );
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    let spec = policy.spec.as_ref().expect("spec");
    let selector = spec.pod_selector.as_ref().expect("selector");
    assert!(
        selector.match_labels.is_none(),
        "an empty podSelector selects every pod"
    );
    assert!(selector.match_expressions.is_none());
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.ingress.is_none(), "no ingress rule is admitted");
    assert!(spec.egress.is_none());
}

#[test]
fn control_plane_policies_select_their_pods_and_gate_the_ports() {
    struct Case {
        name: &'static str,
        policy: NetworkPolicy,
        selector: &'static [(&'static str, &'static str)],
        webhook_port: Option<i32>,
        prometheus_ports: &'static [i32],
    }
    let cases = [
        Case {
            name: CNPG_OPERATOR_POLICY,
            policy: cnpg_operator_ingress("data"),
            selector: &[("app.kubernetes.io/name", "cloudnative-pg")],
            webhook_port: Some(CNPG_OPERATOR_WEBHOOK_PORT),
            prometheus_ports: &[CNPG_OPERATOR_METRICS_PORT],
        },
        Case {
            name: EXTERNAL_SECRETS_POLICY,
            policy: external_secrets_ingress("data"),
            selector: &[("app.kubernetes.io/instance", "external-secrets")],
            webhook_port: Some(EXTERNAL_SECRETS_WEBHOOK_PORT),
            prometheus_ports: &[EXTERNAL_SECRETS_METRICS_PORT, EXTERNAL_SECRETS_READY_PORT],
        },
        Case {
            name: SPARK_OPERATOR_POLICY,
            policy: spark_operator_ingress("data"),
            selector: &[("app.kubernetes.io/instance", "spark-operator")],
            webhook_port: Some(SPARK_OPERATOR_WEBHOOK_PORT),
            prometheus_ports: &[SPARK_OPERATOR_METRICS_PORT],
        },
        Case {
            name: STRIMZI_OPERATOR_POLICY,
            policy: strimzi_operator_ingress("data"),
            selector: &[
                ("name", "strimzi-cluster-operator"),
                ("strimzi.io/kind", "cluster-operator"),
            ],
            webhook_port: None,
            prometheus_ports: &[STRIMZI_OPERATOR_METRICS_PORT],
        },
        Case {
            name: OPERATOR_METRICS_POLICY,
            policy: operator_metrics_ingress("data"),
            selector: &[("app", "stardelt-operator")],
            webhook_port: None,
            prometheus_ports: &[OPERATOR_METRICS_PORT],
        },
        Case {
            name: BARMAN_CLOUD_POLICY,
            policy: barman_cloud_ingress("data"),
            selector: &[("app.kubernetes.io/name", "plugin-barman-cloud")],
            webhook_port: None,
            prometheus_ports: &[],
        },
    ];
    for case in cases {
        let policy = case.policy;
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some(case.name),
            "{}",
            case.name
        );
        assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
        assert_eq!(
            policy
                .metadata
                .labels
                .as_ref()
                .unwrap()
                .get("app.kubernetes.io/part-of")
                .map(String::as_str),
            Some("stardelt"),
            "{}",
            case.name
        );
        let spec = policy.spec.as_ref().expect("spec");
        let selector: BTreeMap<String, String> = case
            .selector
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        assert_eq!(
            spec.pod_selector
                .as_ref()
                .unwrap()
                .match_labels
                .as_ref()
                .unwrap(),
            &selector,
            "{}",
            case.name
        );
        assert_eq!(
            spec.policy_types.as_ref().unwrap(),
            &vec!["Ingress".to_string()],
            "{}",
            case.name
        );
        assert!(spec.egress.is_none(), "{}", case.name);
        let rules = spec.ingress.as_ref().expect("rules");
        let expected_rules = usize::from(case.webhook_port.is_some())
            + usize::from(!case.prometheus_ports.is_empty())
            + usize::from(case.name == BARMAN_CLOUD_POLICY);
        assert_eq!(rules.len(), expected_rules, "{}", case.name);
        let mut webhooks = rules.iter().filter(|r| r.from.is_none());
        if let Some(port_number) = case.webhook_port {
            let rule = webhooks
                .next()
                .unwrap_or_else(|| panic!("{} has no port-only webhook rule", case.name));
            assert_eq!(
                rule.ports.as_ref().unwrap(),
                &vec![port(port_number)],
                "{}",
                case.name
            );
        }
        assert!(
            webhooks.next().is_none(),
            "{} has an unexpected port-only rule",
            case.name
        );
        let prometheus: Vec<_> = rules
            .iter()
            .filter_map(|r| r.from.as_ref())
            .flatten()
            .filter(|p| {
                p.namespace_selector.is_some()
                    && owner_labels(p)
                        .get("app.kubernetes.io/name")
                        .map(String::as_str)
                        == Some("prometheus")
            })
            .collect();
        if case.prometheus_ports.is_empty() {
            assert!(prometheus.is_empty(), "{}", case.name);
        } else {
            assert_eq!(prometheus.len(), 1, "{}", case.name);
            let peer = prometheus[0];
            let ns = peer.namespace_selector.as_ref().unwrap();
            assert!(ns.match_labels.is_none() && ns.match_expressions.is_none());
            assert_eq!(
                owner_labels(peer),
                BTreeMap::from([(
                    "app.kubernetes.io/name".to_string(),
                    "prometheus".to_string()
                )]),
                "{}",
                case.name
            );
            let rule = rules
                .iter()
                .find(|r| r.from.as_ref().is_some_and(|from| from.contains(peer)))
                .expect("the Prometheus rule");
            assert_eq!(
                rule.from.as_ref().unwrap().len(),
                1,
                "{} has extra peers on the Prometheus rule",
                case.name
            );
            assert_eq!(
                rule.ports.as_ref().unwrap(),
                &case
                    .prometheus_ports
                    .iter()
                    .copied()
                    .map(port)
                    .collect::<Vec<_>>(),
                "{}",
                case.name
            );
        }
        for rule in rules {
            for peer in rule.from.iter().flatten() {
                assert!(peer.ip_block.is_none(), "{}", case.name);
            }
        }
    }
}

#[test]
fn barman_cloud_ingress_admits_the_cnpg_instance_pods_and_operator_on_9090() {
    let policy = barman_cloud_ingress("data");
    let spec = policy.spec.as_ref().unwrap();
    let rules = spec.ingress.as_ref().unwrap();
    assert_eq!(rules.len(), 1);
    assert_eq!(
        rules[0].ports.as_ref().unwrap(),
        &vec![port(BARMAN_CLOUD_GRPC_PORT)]
    );
    let peers = rules[0].from.as_ref().expect("peers");
    assert_eq!(peers.len(), 2);
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([(
            "app.kubernetes.io/managed-by".to_string(),
            "cloudnative-pg".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&peers[1]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "cloudnative-pg".to_string()
        )])
    );
    for peer in peers {
        assert!(peer.namespace_selector.is_none());
        assert!(peer.ip_block.is_none());
    }
}

#[test]
fn seaweedfs_policy_selects_the_three_internal_components() {
    let policy = seaweedfs_internal("data");
    let spec = policy.spec.as_ref().expect("spec");
    let pod_sel = spec.pod_selector.as_ref().expect("pod selector");
    let labels = pod_sel.match_labels.as_ref().expect("labels");
    assert_eq!(
        labels.get("app.kubernetes.io/name").map(String::as_str),
        Some("seaweedfs")
    );
    assert_eq!(labels.len(), 1);
    let expressions = pod_sel.match_expressions.as_ref().expect("expressions");
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, "app.kubernetes.io/component");
    assert_eq!(expressions[0].operator, "In");
    assert_eq!(
        expressions[0].values.as_ref().expect("values"),
        &vec![
            "master".to_string(),
            "filer".to_string(),
            "volume".to_string()
        ]
    );
}

#[test]
fn seaweedfs_policy_admits_seaweedfs_on_every_port() {
    let policy = seaweedfs_internal("data");
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.policy_types.as_ref().expect("policy types"),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
    let ingress = spec.ingress.as_ref().expect("ingress");
    assert_eq!(ingress.len(), 3);
    assert!(ingress[0].ports.is_none(), "every port, not a list");
    let from = ingress[0].from.as_ref().expect("from");
    assert_eq!(from.len(), 1);
    assert_eq!(
        owner_labels(&from[0]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "seaweedfs".to_string()
        )])
    );
}

#[test]
fn seaweedfs_policy_admits_a_prometheus_scraper_on_9327() {
    let policy = seaweedfs_internal("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 3);
    assert_scrape_rule(&ingress[1], 9327);
}

#[test]
fn seaweedfs_policy_admits_the_bucket_hook_on_the_data_and_grpc_ports() {
    let policy = seaweedfs_internal("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 3);
    let rule = &ingress[2];
    let peers = rule.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 1);
    assert_eq!(
        owner_labels(&peers[0]),
        BTreeMap::from([("job-name".to_string(), "seaweedfs-bucket-hook".to_string())])
    );
    assert!(peers[0].namespace_selector.is_none());
    assert!(peers[0].ip_block.is_none());
    let ports: Vec<_> = rule
        .ports
        .as_ref()
        .expect("ports")
        .iter()
        .map(|entry| entry.port.clone().expect("a port number"))
        .collect();
    assert_eq!(
        ports,
        vec![
            IntOrString::Int(9333),
            IntOrString::Int(8888),
            IntOrString::Int(19333),
            IntOrString::Int(18888)
        ],
        "master HTTP, filer HTTP, master gRPC, filer gRPC — in the platform manifest's order"
    );
    assert!(
        rule.ports
            .as_ref()
            .unwrap()
            .iter()
            .all(|entry| entry.protocol.as_deref() == Some("TCP"))
    );
}

#[test]
fn seaweedfs_policy_name_matches_the_platform() {
    let policy = seaweedfs_internal("data");
    assert_eq!(policy.metadata.name.as_deref(), Some("seaweedfs-internal"));
    assert_eq!(policy.metadata.name.as_deref(), Some(SEAWEEDFS_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert!(policy.metadata.owner_references.is_none());
}

#[test]
fn seaweedfs_s3_policy_selects_the_s3_gateway() {
    let policy = seaweedfs_s3_ingress("data");
    assert_eq!(policy.metadata.name.as_deref(), Some(SEAWEEDFS_S3_POLICY));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        policy
            .metadata
            .labels
            .as_ref()
            .unwrap()
            .get("app.kubernetes.io/part-of")
            .map(String::as_str),
        Some("stardelt")
    );
    assert!(policy.metadata.owner_references.is_none());
    let spec = policy.spec.as_ref().expect("spec");
    let selector = spec.pod_selector.as_ref().expect("pod selector");
    assert_eq!(
        selector.match_labels.as_ref().unwrap(),
        &BTreeMap::from([
            (
                "app.kubernetes.io/name".to_string(),
                "seaweedfs".to_string()
            ),
            ("app.kubernetes.io/component".to_string(), "s3".to_string()),
        ])
    );
    assert!(selector.match_expressions.is_none());
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    assert!(spec.egress.is_none());
}

#[test]
fn seaweedfs_s3_policy_admits_prometheus_on_9327() {
    let policy = seaweedfs_s3_ingress("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 2);
    assert_scrape_rule(&ingress[0], SEAWEEDFS_S3_METRICS_PORT);
}

#[test]
fn seaweedfs_s3_policy_admits_exactly_the_s3_callers_on_8333() {
    let policy = seaweedfs_s3_ingress("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    let rule = &ingress[1];
    assert_eq!(rule.ports.as_ref().unwrap(), &vec![port(SEAWEEDFS_S3_PORT)]);
    let peers = rule.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 12, "{peers:?}");
    assert!(peers.iter().all(|p| p.ip_block.is_none()));

    let label_peers: Vec<&NetworkPolicyPeer> = peers
        .iter()
        .filter(|p| p.pod_selector.as_ref().unwrap().match_labels.is_some())
        .collect();
    assert_eq!(
        label_peers.len(),
        9,
        "named label peers and cross-ns label peers"
    );
    // Same-namespace label peers carry no namespace selector.
    for peer in &label_peers[..6] {
        assert!(peer.namespace_selector.is_none(), "{peer:?}");
    }
    assert_eq!(
        owner_labels(label_peers[0]),
        BTreeMap::from([
            (
                "app.kubernetes.io/name".to_string(),
                "lakekeeper".to_string()
            ),
            (
                "app.kubernetes.io/component".to_string(),
                "catalog".to_string()
            ),
        ])
    );
    assert_eq!(
        owner_labels(label_peers[1]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "trino".to_string())])
    );
    assert_eq!(
        owner_labels(label_peers[2]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(label_peers[3]),
        BTreeMap::from([("tier".to_string(), "airflow".to_string())])
    );
    assert_eq!(
        owner_labels(label_peers[4]),
        BTreeMap::from([(
            "app.kubernetes.io/managed-by".to_string(),
            "cloudnative-pg".to_string()
        )])
    );
    assert_eq!(
        owner_labels(label_peers[5]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "seaweedfs".to_string()
        )])
    );

    // Cross-namespace label peers: compute StreamApp, demo sandbox, restore proof.
    let ns_name = |peer: &NetworkPolicyPeer| {
        peer.namespace_selector
            .as_ref()
            .and_then(|ns| ns.match_labels.as_ref())
            .and_then(|l| l.get("kubernetes.io/metadata.name"))
            .cloned()
    };
    assert_eq!(
        owner_labels(label_peers[6]),
        BTreeMap::from([("stardelt.io/component".to_string(), "stream".to_string())])
    );
    assert_eq!(ns_name(label_peers[6]).as_deref(), Some("data-compute"));
    assert_eq!(
        owner_labels(label_peers[7]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "spark-demo".to_string()
        )])
    );
    assert_eq!(
        ns_name(label_peers[7]).as_deref(),
        Some("stardelt-demo-spark")
    );
    assert_eq!(
        owner_labels(label_peers[8]),
        BTreeMap::from([(
            "app.kubernetes.io/managed-by".to_string(),
            "cloudnative-pg".to_string()
        )])
    );
    assert_eq!(ns_name(label_peers[8]).as_deref(), Some("stardelt-restore"));

    // The In(...) peer: pipeline tasks, backups and bucket init.
    let pipeline = peers
        .iter()
        .find(|p| {
            p.pod_selector
                .as_ref()
                .unwrap()
                .match_expressions
                .as_ref()
                .is_some_and(|e| e[0].operator == "In")
        })
        .expect("In(...) peer");
    assert!(pipeline.namespace_selector.is_none());
    let expr = &pipeline
        .pod_selector
        .as_ref()
        .unwrap()
        .match_expressions
        .as_ref()
        .unwrap()[0];
    assert_eq!(expr.key, "app.kubernetes.io/name");
    assert_eq!(
        expr.values.as_ref().unwrap(),
        &vec![
            "pipeline-notebook".to_string(),
            "pipeline-spark-pipeline".to_string(),
            "pipeline-python".to_string(),
            "pipeline-dbt".to_string(),
            "pipeline-delta-snapshot".to_string(),
            "pipeline-delta-copy".to_string(),
            "lakehouse-backup".to_string(),
            "offsite-backup".to_string(),
            "superset-pg-dump".to_string(),
            "airflow-pg-dump".to_string(),
            "s3-bucket-init".to_string(),
        ]
    );

    // Compute namespace Exists peers: Spark role and Spark Connect.
    let exists: Vec<&NetworkPolicyPeer> = peers
        .iter()
        .filter(|p| {
            p.pod_selector
                .as_ref()
                .unwrap()
                .match_expressions
                .as_ref()
                .is_some_and(|e| e[0].operator == "Exists")
        })
        .collect();
    assert_eq!(exists.len(), 2, "{exists:?}");
    for peer in &exists {
        assert_eq!(ns_name(peer).as_deref(), Some("data-compute"));
    }
    let keys: Vec<&str> = exists
        .iter()
        .map(|p| {
            p.pod_selector
                .as_ref()
                .unwrap()
                .match_expressions
                .as_ref()
                .unwrap()[0]
                .key
                .as_str()
        })
        .collect();
    assert_eq!(
        keys,
        vec!["spark-role", "sparkoperator.k8s.io/connect-name"]
    );

    // 9101 stays closed and the excluded components are not peers.
    let ports: Vec<_> = ingress
        .iter()
        .flat_map(|r| r.ports.as_ref().cloned().unwrap_or_default())
        .map(|p| p.port)
        .collect();
    assert_eq!(
        ports,
        vec![
            Some(IntOrString::Int(SEAWEEDFS_S3_METRICS_PORT)),
            Some(IntOrString::Int(SEAWEEDFS_S3_PORT)),
        ],
        "9327 and 8333 only; 9101 stays closed"
    );
    let debug = format!("{peers:?}");
    for excluded in [
        "singleuser-server",
        "superset",
        "keycloak",
        "openfga",
        "openbao",
    ] {
        assert!(
            !debug.contains(&format!("\"{excluded}\"")),
            "{excluded} must not be a peer: {debug}"
        );
    }
}

/// A scrape rule's only peer: the Prometheus pod labels in any namespace, and one TCP port.
fn assert_scrape_rule(rule: &NetworkPolicyIngressRule, expected_port: i32) {
    let peers = rule.from.as_ref().expect("peers");
    assert_eq!(peers.len(), 1, "{peers:?}");
    let scraper = &peers[0];
    let ns = scraper
        .namespace_selector
        .as_ref()
        .expect("any-namespace selector");
    assert!(ns.match_labels.is_none(), "{ns:?}");
    assert!(ns.match_expressions.is_none(), "{ns:?}");
    assert!(scraper.ip_block.is_none());
    assert_eq!(
        owner_labels(scraper),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "prometheus".to_string()
        )])
    );
    assert_eq!(rule.ports.as_ref().unwrap(), &vec![port(expected_port)]);
}

#[test]
fn openfga_policy_admits_a_prometheus_scraper_on_2112() {
    let policy = openfga_ingress("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 2);
    assert_scrape_rule(&ingress[1], 2112);
}

#[test]
fn lakekeeper_policy_admits_a_prometheus_scraper_on_9000() {
    let policy = lakekeeper_ingress("data");
    let ingress = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 3);
    assert_scrape_rule(&ingress[2], 9000);
}

fn owner_labels(peer: &NetworkPolicyPeer) -> BTreeMap<String, String> {
    peer.pod_selector
        .as_ref()
        .expect("pod selector")
        .match_labels
        .clone()
        .expect("labels")
}

#[test]
fn a_group_cluster_admits_the_owner_group_nova_and_airflow() {
    let owner = crate::crd::SparkClusterOwner {
        group: Some("mobility-analytics".into()),
        user: None,
    };
    let policy = spark_connect_ingress("trial", "data", &owner).expect("policy");
    assert_eq!(policy.metadata.name.as_deref(), Some("spc-trial-ingress"));
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data"));
    assert!(policy.metadata.owner_references.is_none());
    let spec = policy.spec.as_ref().expect("spec");
    assert_eq!(
        spec.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "sparkoperator.k8s.io/connect-name".to_string(),
            "spc-trial".to_string()
        )])
    );
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string()]
    );
    let ingress = spec.ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 2);
    assert_eq!(ingress[0].ports.as_ref().unwrap(), &vec![port(15002)]);
    let from = ingress[0].from.as_ref().unwrap();
    // Eight peers: the four clients once per namespace (#1112 slice 2).
    assert_eq!(from.len(), 8, "{from:?}");
    assert_eq!(
        owner_labels(&from[0]),
        BTreeMap::from([(
            "stardelt.io/group.mobility-analytics".to_string(),
            "true".to_string()
        )])
    );
    assert_eq!(
        owner_labels(&from[1]),
        BTreeMap::from([("app.kubernetes.io/name".to_string(), "nova".to_string())])
    );
    assert_eq!(
        owner_labels(&from[2]),
        BTreeMap::from([
            ("release".to_string(), "airflow".to_string()),
            ("component".to_string(), "worker".to_string()),
        ])
    );
    assert_eq!(
        owner_labels(&from[3]),
        BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            "spc-trial-auth".to_string()
        )]),
        "the cluster's own front reaches its server"
    );
    // The compute half mirrors the platform half's pod labels.
    for (index, peer) in from.iter().enumerate().take(8) {
        let expected_ns = if index < 4 { "data" } else { "data-compute" };
        assert_eq!(
            peer.namespace_selector
                .as_ref()
                .unwrap()
                .match_labels
                .as_ref()
                .unwrap(),
            &BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                expected_ns.to_string()
            )]),
            "peer {index} must name its own namespace: {peer:?}"
        );
    }
    assert_eq!(owner_labels(&from[4]), owner_labels(&from[0]));
    assert_eq!(owner_labels(&from[5]), owner_labels(&from[1]));
    assert_eq!(owner_labels(&from[6]), owner_labels(&from[2]));
    assert_eq!(owner_labels(&from[7]), owner_labels(&from[3]));
    // The cluster's own executors reach the driver's RPC and block-manager ports.
    let executor_from = ingress[1].from.as_ref().unwrap();
    assert_eq!(executor_from.len(), 1, "{executor_from:?}");
    assert_eq!(
        owner_labels(&executor_from[0]),
        BTreeMap::from([("spark-role".to_string(), "executor".to_string())])
    );
    assert_eq!(
        ingress[1].ports.as_ref().unwrap(),
        &vec![port(SPARK_DRIVER_RPC_PORT), port(SPARK_BLOCK_MANAGER_PORT)]
    );
}

#[test]
fn a_person_cluster_admits_that_person() {
    let owner = crate::crd::SparkClusterOwner {
        group: None,
        user: Some("ana".into()),
    };
    let policy = spark_connect_ingress("trial", "data", &owner).expect("policy");
    let spec = policy.spec.as_ref().expect("spec");
    let from = spec.ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .expect("peer");
    assert_eq!(
        owner_labels(&from[0]),
        BTreeMap::from([("stardelt.io/user".to_string(), "ana".to_string())])
    );
    let keys = from
        .iter()
        .flat_map(|p| owner_labels(p).into_keys())
        .collect::<Vec<_>>();
    assert!(!keys.iter().any(|key| key.contains("group.")), "{keys:?}");
}

#[test]
fn an_owner_that_cannot_be_a_label_is_refused() {
    let spaced = crate::crd::SparkClusterOwner {
        group: Some("Analytics Team".into()),
        user: None,
    };
    let err = spark_connect_ingress("trial", "data", &spaced).unwrap_err();
    assert!(err.contains("Analytics Team"), "{err}");

    let long = crate::crd::SparkClusterOwner {
        group: Some("a".repeat(60)),
        user: None,
    };
    assert!(spark_connect_ingress("trial", "data", &long).is_err());
}

#[test]
fn a_connect_server_admits_platform_and_compute_clients() {
    let owner = crate::crd::SparkClusterOwner {
        group: Some("mobility-analytics".into()),
        user: None,
    };
    let policy = spark_connect_ingress("trial", "stardelt", &owner).expect("policy");
    let from = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[0]
        .from
        .as_ref()
        .unwrap();
    let namespaces: Vec<String> = from
        .iter()
        .map(|p| {
            p.namespace_selector
                .as_ref()
                .unwrap()
                .match_labels
                .as_ref()
                .unwrap()
                .get("kubernetes.io/metadata.name")
                .unwrap()
                .clone()
        })
        .collect();
    assert_eq!(
        namespaces,
        vec![
            "stardelt",
            "stardelt",
            "stardelt",
            "stardelt",
            "stardelt-compute",
            "stardelt-compute",
            "stardelt-compute",
            "stardelt-compute",
        ]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>(),
        "{from:?}"
    );
    // The executor rule stays same-namespace: the executors move with the server.
    let executor_from = policy.spec.as_ref().unwrap().ingress.as_ref().unwrap()[1]
        .from
        .as_ref()
        .unwrap();
    assert_eq!(executor_from.len(), 1);
    assert!(executor_from[0].namespace_selector.is_none());
}

#[test]
fn pipeline_notebook_egress_selects_the_task_pods() {
    let policy = pipeline_notebook_egress("data", &[]);
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(PIPELINE_NOTEBOOK_POLICY)
    );
    let spec = policy.spec.as_ref().unwrap();
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Egress".to_string()]
    );
    assert!(spec.ingress.is_none());
    let selector = spec.pod_selector.as_ref().unwrap();
    assert!(selector.match_labels.is_none());
    let expressions = selector.match_expressions.as_ref().unwrap();
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, "app.kubernetes.io/name");
    assert_eq!(expressions[0].operator, "In");
    assert_eq!(
        expressions[0].values.as_ref().unwrap(),
        &vec![
            PIPELINE_NOTEBOOK_LABEL.to_string(),
            PIPELINE_SPARK_PIPELINE_LABEL.to_string(),
            PIPELINE_PYTHON_LABEL.to_string(),
            PIPELINE_DBT_LABEL.to_string(),
        ]
    );
    for label in ["pipeline-python", "pipeline-dbt"] {
        assert!(
            expressions[0]
                .values
                .as_ref()
                .unwrap()
                .contains(&label.to_string()),
            "{label}"
        );
    }
    assert!(
        expressions[0]
            .values
            .as_ref()
            .unwrap()
            .contains(&"pipeline-notebook".to_string())
    );
    assert!(
        expressions[0]
            .values
            .as_ref()
            .unwrap()
            .contains(&"pipeline-spark-pipeline".to_string())
    );
}

#[test]
fn pipeline_notebook_egress_allows_trino_s3_dns_and_public_only() {
    let policy = pipeline_notebook_egress("data", &[]);
    let spec = policy.spec.as_ref().unwrap();
    let rules = spec.egress.as_ref().unwrap();
    assert_eq!(rules.len(), 6);

    // Rule 1: DNS on TCP and UDP 53.
    let dns = rules[0].ports.as_ref().unwrap();
    let mut dns_ports: Vec<(i32, String)> = dns
        .iter()
        .map(|p| {
            let number = match &p.port {
                Some(IntOrString::Int(n)) => *n,
                other => panic!("expected an int port, got {other:?}"),
            };
            (number, p.protocol.clone().unwrap())
        })
        .collect();
    dns_ports.sort();
    assert_eq!(
        dns_ports,
        vec![(53, "TCP".to_string()), (53, "UDP".to_string())]
    );

    // Rule 2: the query engine on 8443.
    let trino_peers = rules[1].to.as_ref().unwrap();
    assert_eq!(trino_peers.len(), 1);
    let trino = trino_peers[0]
        .pod_selector
        .as_ref()
        .unwrap()
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(trino.get("app.kubernetes.io/name").unwrap(), "trino");
    assert_eq!(
        trino.get("app.kubernetes.io/component").unwrap(),
        "coordinator"
    );
    assert_eq!(
        rules[1].ports.as_ref().unwrap()[0].port,
        Some(IntOrString::Int(8443))
    );

    // Rule 3: the S3 gateway on 8333.
    let s3_peers = rules[2].to.as_ref().unwrap();
    assert_eq!(s3_peers.len(), 1);
    let s3 = s3_peers[0]
        .pod_selector
        .as_ref()
        .unwrap()
        .match_labels
        .as_ref()
        .unwrap();
    assert_eq!(s3.get("app.kubernetes.io/name").unwrap(), "seaweedfs");
    assert_eq!(s3.get("app.kubernetes.io/component").unwrap(), "s3");
    assert_eq!(
        rules[2].ports.as_ref().unwrap()[0].port,
        Some(IntOrString::Int(8333))
    );

    // Rule 4: a group's Spark Connect server on 15002, selected by its connect label,
    // in the platform namespace and in the compute namespace (#1112 slice 2).
    let spark_peers = rules[3].to.as_ref().unwrap();
    assert_eq!(spark_peers.len(), 2, "{spark_peers:?}");
    assert!(spark_peers[0].namespace_selector.is_none());
    for peer in spark_peers {
        let spark = peer
            .pod_selector
            .as_ref()
            .unwrap()
            .match_expressions
            .as_ref()
            .unwrap();
        assert_eq!(spark.len(), 1);
        assert_eq!(spark[0].key, CONNECT_POD_LABEL);
        assert_eq!(spark[0].operator, "Exists");
        assert!(spark[0].values.is_none());
    }
    assert_eq!(
        spark_peers[1]
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "data-compute".to_string()
        )]),
        "the second peer must be the compute namespace, derived from the argument"
    );
    assert_eq!(
        rules[3].ports.as_ref().unwrap()[0].port,
        Some(IntOrString::Int(15002))
    );

    // Rule 5: the public internet, every private range and the metadata address excepted.
    let public = rules[4].to.as_ref().unwrap();
    assert_eq!(public.len(), 1);
    let block = public[0].ip_block.as_ref().unwrap();
    assert_eq!(block.cidr, "0.0.0.0/0");
    assert_eq!(
        block.except.as_ref().unwrap(),
        &vec![
            "10.0.0.0/8".to_string(),
            "172.16.0.0/12".to_string(),
            "192.168.0.0/16".to_string(),
            "169.254.169.254/32".to_string(),
        ]
    );
    assert!(rules[4].ports.is_none());
}

#[test]
fn notebook_public_egress_selects_members_only_and_excepts_every_private_range() {
    let policy = notebook_public_egress("data");
    // The literal, not the constant: the platform's manifest carries this name.
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some("notebook-public-egress")
    );
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(NOTEBOOK_PUBLIC_EGRESS_POLICY)
    );
    let spec = policy.spec.as_ref().unwrap();
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Egress".to_string()]
    );
    assert!(spec.ingress.is_none());
    let selector = spec.pod_selector.as_ref().unwrap();
    let labels = selector.match_labels.as_ref().unwrap();
    assert_eq!(labels.len(), 1);
    assert_eq!(labels.get("component").unwrap(), "singleuser-server");
    let expressions = selector.match_expressions.as_ref().unwrap();
    assert_eq!(expressions.len(), 1);
    assert_eq!(expressions[0].key, "stardelt.io/group.visitors");
    assert_eq!(expressions[0].operator, "DoesNotExist");
    assert!(expressions[0].values.is_none());
    let rules = spec.egress.as_ref().unwrap();
    assert_eq!(rules.len(), 1);
    let peers = rules[0].to.as_ref().unwrap();
    assert_eq!(peers.len(), 1);
    let block = peers[0].ip_block.as_ref().unwrap();
    assert_eq!(block.cidr, "0.0.0.0/0");
    assert_eq!(
        block.except.as_ref().unwrap(),
        &vec![
            "10.0.0.0/8".to_string(),
            "172.16.0.0/12".to_string(),
            "192.168.0.0/16".to_string(),
            "169.254.0.0/16".to_string(),
            "100.64.0.0/10".to_string(),
        ]
    );
    assert!(rules[0].ports.is_none());
}

#[test]
fn pipeline_notebook_egress_reaches_the_platform_idp_and_no_private_https() {
    let policy = pipeline_notebook_egress("data", &[]);
    let rules = policy.spec.unwrap().egress.unwrap();
    let idp = rules.last().unwrap();
    assert_eq!(
        idp.to.as_ref().unwrap(),
        &vec![peer(&[("app.kubernetes.io/name", "keycloak")])]
    );
    assert_eq!(
        idp.ports.as_ref().unwrap(),
        &vec![NetworkPolicyPort {
            port: Some(IntOrString::Int(8080)),
            end_port: None,
            protocol: Some("TCP".to_string()),
        }]
    );
    // No rule reaches a private address on a port other than DNS.
    for rule in &rules {
        for peer in rule.to.as_ref().unwrap() {
            if let Some(block) = &peer.ip_block
                && block.cidr != "0.0.0.0/0"
            {
                let ports = rule.ports.as_ref().unwrap();
                assert!(ports.iter().all(|p| p.port == Some(IntOrString::Int(53))));
            }
        }
    }
}

#[test]
fn pipeline_notebook_egress_reaches_an_external_idp_range_on_https_only() {
    let policy = pipeline_notebook_egress("data", &["10.20.0.0/16".to_string()]);
    let rules = policy.spec.unwrap().egress.unwrap();
    assert_eq!(rules.len(), 7);
    let idp = rules.last().unwrap();
    assert_eq!(idp.to.as_ref().unwrap().len(), 1);
    assert_eq!(
        idp.to.as_ref().unwrap()[0]
            .ip_block
            .as_ref()
            .expect("an ipBlock peer")
            .cidr,
        "10.20.0.0/16"
    );
    assert_eq!(idp.ports.as_ref().unwrap(), &vec![port(443)]);
}

#[test]
fn no_pipeline_notebook_peer_opens_every_namespace() {
    let policy = pipeline_notebook_egress("data", &[]);
    let spec = policy.spec.as_ref().unwrap();
    for rule in spec.egress.as_ref().unwrap() {
        for peer in rule.to.as_ref().unwrap() {
            if let Some(selector) = &peer.namespace_selector {
                assert!(
                    selector.match_labels.is_some(),
                    "an empty namespaceSelector admits every namespace"
                );
            }
        }
    }
}

#[test]
fn compute_default_denies_all_but_same_namespace_ingress() {
    let policy = compute_default(
        "data",
        &[
            ("10.43.0.1".to_string(), 443),
            ("192.168.178.135".to_string(), 6443),
        ],
    );
    assert_eq!(
        policy.metadata.name.as_deref(),
        Some(COMPUTE_DEFAULT_POLICY)
    );
    assert_eq!(policy.metadata.namespace.as_deref(), Some("data-compute"));
    let spec = policy.spec.as_ref().unwrap();
    let selector = spec.pod_selector.as_ref().unwrap();
    assert_eq!(selector.match_labels.as_ref().unwrap(), &BTreeMap::new());
    assert!(selector.match_expressions.is_none());
    assert_eq!(
        spec.policy_types.as_ref().unwrap(),
        &vec!["Ingress".to_string(), "Egress".to_string()]
    );
    let ingress = spec.ingress.as_ref().unwrap();
    assert_eq!(ingress.len(), 1);
    let from = ingress[0].from.as_ref().unwrap();
    assert_eq!(from.len(), 1);
    let only = &from[0];
    assert_eq!(
        only.pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::new()
    );
    assert!(only.namespace_selector.is_none());
    assert!(only.ip_block.is_none());
}

#[test]
fn compute_default_egress_reaches_only_the_listed_peers() {
    let policy = compute_default(
        "data",
        &[
            ("10.43.0.1".to_string(), 443),
            ("192.168.178.135".to_string(), 6443),
        ],
    );
    let rules = policy.spec.as_ref().unwrap().egress.as_ref().unwrap();
    assert_eq!(rules.len(), 9);

    // Rule 0: DNS: kube-system and the three private ranges, UDP and TCP 53.
    let dns = rules[0].to.as_ref().unwrap();
    assert_eq!(dns.len(), 4);
    assert_eq!(
        dns[0]
            .namespace_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap()
            .get("kubernetes.io/metadata.name")
            .map(String::as_str),
        Some("kube-system")
    );
    let mut ranges: Vec<String> = dns[1..]
        .iter()
        .map(|p| p.ip_block.as_ref().unwrap().cidr.clone())
        .collect();
    ranges.sort();
    assert_eq!(
        ranges,
        vec!["10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16"]
    );
    let mut dns_ports: Vec<(i32, String)> = rules[0]
        .ports
        .as_ref()
        .unwrap()
        .iter()
        .map(|p| {
            let number = match &p.port {
                Some(IntOrString::Int(n)) => *n,
                other => panic!("expected an int port, got {other:?}"),
            };
            (number, p.protocol.clone().unwrap())
        })
        .collect();
    dns_ports.sort();
    assert_eq!(
        dns_ports,
        vec![(53, "TCP".to_string()), (53, "UDP".to_string())]
    );

    // Rule 1: same namespace, any port.
    let same = rules[1].to.as_ref().unwrap();
    assert_eq!(same.len(), 1);
    assert_eq!(
        same[0]
            .pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap(),
        &BTreeMap::new()
    );
    assert!(same[0].namespace_selector.is_none());
    assert!(same[0].ip_block.is_none());

    // Rules 2-5: platform pods in namespace `data` on their one port.
    let expected: [(i32, &[(&str, &str)]); 4] = [
        (8181, &[("app.kubernetes.io/name", "lakekeeper")]),
        (8080, &[("app.kubernetes.io/name", "keycloak")]),
        (
            8333,
            &[
                ("app.kubernetes.io/name", "seaweedfs"),
                ("app.kubernetes.io/component", "s3"),
            ],
        ),
        (9092, &[("app.kubernetes.io/name", "kafka")]),
    ];
    for (offset, (number, labels)) in expected.iter().enumerate() {
        let rule = &rules[2 + offset];
        let peers = rule.to.as_ref().unwrap();
        assert_eq!(peers.len(), 1);
        let peer = &peers[0];
        assert_eq!(
            peer.namespace_selector
                .as_ref()
                .unwrap()
                .match_labels
                .as_ref()
                .unwrap()
                .get("kubernetes.io/metadata.name")
                .map(String::as_str),
            Some("data")
        );
        let got = peer
            .pod_selector
            .as_ref()
            .unwrap()
            .match_labels
            .as_ref()
            .unwrap();
        assert_eq!(got.len(), labels.len());
        for (key, value) in *labels {
            assert_eq!(got.get(*key).map(String::as_str), Some(*value));
        }
        assert_eq!(rule.ports.as_ref().unwrap(), &vec![port(*number)]);
    }

    // Rule 6: the Kubernetes API ClusterIP on 443.
    let api = rules[6].to.as_ref().unwrap();
    assert_eq!(api.len(), 1);
    let block = api[0].ip_block.as_ref().unwrap();
    assert_eq!(block.cidr, "10.43.0.1/32");
    assert!(block.except.is_none());
    assert_eq!(rules[6].ports.as_ref().unwrap(), &vec![port(443)]);

    // Rule 7: the apiserver Endpoints address on its endpoint port.
    let endpoint = rules[7].to.as_ref().unwrap();
    assert_eq!(endpoint.len(), 1);
    let block = endpoint[0].ip_block.as_ref().unwrap();
    assert_eq!(block.cidr, "192.168.178.135/32");
    assert!(block.except.is_none());
    assert_eq!(rules[7].ports.as_ref().unwrap(), &vec![port(6443)]);

    // Rule 8: the public internet, never a private range or the metadata address.
    let public = rules[8].to.as_ref().unwrap();
    assert_eq!(public.len(), 1);
    let block = public[0].ip_block.as_ref().unwrap();
    assert_eq!(block.cidr, "0.0.0.0/0");
    assert_eq!(
        block.except.as_ref().unwrap(),
        &vec![
            "10.0.0.0/8".to_string(),
            "172.16.0.0/12".to_string(),
            "192.168.0.0/16".to_string(),
            "169.254.0.0/16".to_string(),
        ]
    );
    assert!(rules[8].ports.is_none());
}

#[test]
fn compute_default_has_no_unbounded_private_peer() {
    let policy = compute_default(
        "data",
        &[
            ("10.43.0.1".to_string(), 443),
            ("192.168.178.135".to_string(), 6443),
        ],
    );
    let rules = policy.spec.as_ref().unwrap().egress.as_ref().unwrap();
    for (index, rule) in rules.iter().enumerate() {
        for peer in rule.to.as_ref().unwrap() {
            if let Some(selector) = &peer.namespace_selector {
                assert!(
                    selector
                        .match_labels
                        .as_ref()
                        .is_some_and(|labels| !labels.is_empty()),
                    "a rule has an empty namespaceSelector: rule {index}"
                );
            }
            if index != 1
                && let Some(selector) = &peer.pod_selector
            {
                let non_empty = selector
                    .match_labels
                    .as_ref()
                    .is_some_and(|labels| !labels.is_empty())
                    || selector
                        .match_expressions
                        .as_ref()
                        .is_some_and(|expressions| !expressions.is_empty());
                assert!(non_empty, "a rule has an empty podSelector: rule {index}");
            }
            assert!(
                peer.pod_selector.is_some()
                    || peer.namespace_selector.is_some()
                    || peer.ip_block.is_some(),
                "a rule's peer selects nothing: rule {index}"
            );
        }
        let platform_peer = rule.to.as_ref().unwrap().iter().any(|peer| {
            peer.namespace_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .and_then(|labels| labels.get("kubernetes.io/metadata.name"))
                .is_some_and(|namespace| namespace == "data")
        });
        if platform_peer {
            for port in rule.ports.as_ref().unwrap_or(&Vec::new()) {
                let number = match &port.port {
                    Some(IntOrString::Int(n)) => *n,
                    other => panic!("expected an int port, got {other:?}"),
                };
                assert!(
                    [8181, 8080, 8333, 9092].contains(&number),
                    "a platform rule opens port {number}: rule {index}"
                );
            }
        }
    }
}
