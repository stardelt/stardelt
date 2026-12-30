use std::collections::BTreeMap;
use std::sync::Mutex;

use super::*;
use crate::helm::OWNER_MARKER;
use crate::helm::testing::RecordingRunner;

/// The tests describe one release, so the plan holds one component.
fn plan() -> Vec<ComponentPlan> {
    vec![ComponentPlan {
        name: "trino",
        chart: Some("trino/trino"),
    }]
}

/// Overrides that change the release fingerprint when `workers` changes.
fn overrides(workers: u8) -> ComponentValues {
    let mut values = ComponentValues::default();
    values.set.insert(
        "trino".into(),
        BTreeMap::from([("server.workers".to_string(), workers.to_string())]),
    );
    values
}

fn overrides_context(values: &ComponentValues) -> OverridesContext<'_> {
    OverridesContext {
        scope_namespace: Some("stardelt"),
        overrides: values,
        profile: Profile::Demo,
        identity: false,
        base_domain: Some("data.example.com"),
        issuer: None,
        trino_warehouses: None,
        streaming: false,
    }
}

/// A helm double that answers `helm history` like a release this operator owns.
fn helm_stub() -> Arc<RecordingRunner> {
    let helm = Arc::new(RecordingRunner::default());
    helm.reply(
        "history",
        format!(r#"[{{"revision":1,"description":"{OWNER_MARKER}"}}]"#),
    );
    helm
}

fn upgrades(helm: &RecordingRunner) -> usize {
    helm.calls
        .lock()
        .expect("calls poisoned")
        .iter()
        .filter(|call| call.args.first().map(String::as_str) == Some("upgrade"))
        .count()
}

/// The verbs of the recorded helm calls, in order.
fn verbs(helm: &RecordingRunner) -> Vec<String> {
    helm.calls
        .lock()
        .expect("calls poisoned")
        .iter()
        .map(|call| call.args.first().cloned().unwrap_or_default())
        .collect()
}

/// `DeploymentList` items with `ready` of `desired` replicas ready.
fn deployment_list(ready: i32, desired: i32) -> String {
    format!(
        r#"[{{"metadata":{{"name":"trino-coordinator","namespace":"stardelt"}},"spec":{{"replicas":{desired}}},"status":{{"readyReplicas":{ready}}}}}]"#
    )
}

/// One Connection JSON value for the source-catalog tests (#1895 slice B).
fn readable_connection(name: &str, group: &str) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": name, "namespace": "stardelt" },
        "spec": {
            "scope": "group",
            "ownerGroup": group,
            "type": "postgresql",
            "config": { "host": "crm.example.com", "database": "analytics" },
            "secret": { "keys": ["user", "password"] },
            "readableAsCatalog": true
        }
    })
}

/// One `iceberg-rest` Connection JSON value for the external-catalog rendering tests.
fn iceberg_rest_connection(
    name: &str,
    group: &str,
    config: serde_json::Value,
    keys: &[&str],
) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": name, "namespace": "stardelt" },
        "spec": {
            "scope": "group",
            "ownerGroup": group,
            "type": "iceberg-rest",
            "config": config,
            "secret": { "keys": keys },
            "readableAsCatalog": true
        }
    })
}

/// One `delta` Connection JSON value for the delta source-catalog tests (#81 slice 1b).
fn delta_connection(
    name: &str,
    group: &str,
    hive_metastore_uri: Option<&str>,
    s3_endpoint: Option<&str>,
    keys: &[&str],
) -> serde_json::Value {
    let mut config = serde_json::Map::new();
    if let Some(uri) = hive_metastore_uri {
        config.insert("hiveMetastoreUri".to_string(), serde_json::json!(uri));
    }
    if let Some(endpoint) = s3_endpoint {
        config.insert("s3Endpoint".to_string(), serde_json::json!(endpoint));
    }
    let mut spec = serde_json::json!({
        "scope": "group",
        "ownerGroup": group,
        "type": "delta",
        "config": config,
        "readableAsCatalog": true
    });
    if !keys.is_empty() {
        spec["secret"] = serde_json::json!({ "keys": keys });
    }
    serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": name, "namespace": "stardelt" },
        "spec": spec
    })
}

/// One Ready Catalog JSON value for the catalog-domain rendering tests.
fn ready_catalog(name: &str, grants: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Catalog",
        "metadata": { "name": name, "namespace": "stardelt" },
        "spec": {
            "lakehouseRef": { "name": "main" },
            "owner": "stardelt-users",
            "grants": grants
        },
        "status": { "phase": "Ready" }
    })
}

/// A kube client whose DeploymentList items come from `primary` or
/// `fallback`, chosen by the label selector of the request; the
/// StatefulSetList is always empty. Every request URL is recorded.
fn mock_client(primary: &str, fallback: &str) -> (Client, Arc<Mutex<Vec<String>>>) {
    mock_client_with(primary, fallback, "[]", "[]")
}

/// `mock_client` plus the Connection and Catalog lists the Trino values read (#1895 slice B).
fn mock_client_with(
    primary: &str,
    fallback: &str,
    connections: &str,
    catalogs: &str,
) -> (Client, Arc<Mutex<Vec<String>>>) {
    let requests: Arc<Mutex<Vec<String>>> = Arc::default();
    let recorder = requests.clone();
    let (primary, fallback) = (primary.to_string(), fallback.to_string());
    let connections = connections.to_string();
    let catalogs = catalogs.to_string();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        recorder
            .lock()
            .expect("requests poisoned")
            .push(format!("{path}?{query}"));
        let (api, kind, items) = if path.ends_with("/connections") {
            (
                "stardelt.io/v1alpha1",
                "ConnectionList",
                connections.clone(),
            )
        } else if path.ends_with("/catalogs") {
            ("stardelt.io/v1alpha1", "CatalogList", catalogs.clone())
        } else if path.ends_with("deployments") {
            let items = if query.contains("release%3D") {
                fallback.clone()
            } else {
                primary.clone()
            };
            ("apps/v1", "DeploymentList", items)
        } else {
            ("apps/v1", "StatefulSetList", "[]".to_string())
        };
        let document = format!(
            r#"{{"apiVersion":"{api}","kind":"{kind}","metadata":{{"resourceVersion":"1"}},"items":{items}}}"#
        );
        std::future::ready(Ok::<_, std::convert::Infallible>(
            http::Response::builder()
                .status(200)
                .header("content-type", "application/json")
                .body(kube::client::Body::from(document.into_bytes()))
                .expect("valid mock response"),
        ))
    });
    (Client::new(service, "stardelt"), requests)
}

#[tokio::test]
async fn the_identity_issuer_comes_from_the_store() {
    let (client, requests) = mock_client("[]", "[]");
    // #274 rule 5: the reconcile reads the identity contract from the cached store, so the
    // mock client must never see a request for the ConfigMap.
    let (identity, mut writer) = kube::runtime::reflector::store();
    let contract: ConfigMap = serde_json::from_value(serde_json::json!({
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": { "name": crate::identity::CONFIGMAP_NAME, "namespace": "data" },
        "data": { "issuerUrl": "https://id.example/realms/stardelt" }
    }))
    .expect("deserialize ConfigMap");
    writer.apply_watcher_event(&kube::runtime::watcher::Event::Apply(contract));
    let ctx = Context {
        identity,
        ..Context::new(client, helm_stub())
    };

    assert_eq!(
        identity_issuer(&ctx, "data"),
        Some("https://id.example/realms/stardelt".to_string())
    );
    assert_eq!(identity_issuer(&ctx, "other"), None);
    assert!(identity_contract_present(&ctx, "data"));
    assert!(!identity_contract_present(&ctx, "other"));
    let requests = requests.lock().expect("requests poisoned");
    assert!(
        !requests
            .iter()
            .any(|request| request.contains(crate::identity::CONFIGMAP_NAME)),
        "the store must answer without a request: {requests:?}"
    );
}

#[test]
fn ready_from_counts_matches_replica_truth() {
    assert!(!ready_from_counts(0, 0), "no workloads is not ready");
    assert!(!ready_from_counts(1, 2));
    assert!(ready_from_counts(2, 2));
}

#[tokio::test]
async fn workloads_that_are_not_ready_do_not_report_ready() {
    let helm = helm_stub();
    // The primary (instance) selector finds nothing; the JupyterHub-style
    // `release=` fallback returns the workloads.
    let (client, requests) = mock_client("[]", &deployment_list(0, 2));
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();

    let outcome = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&values),
        false,
        false,
        &[],
    )
    .await;

    assert_eq!(upgrades(&helm), 1, "the release was applied");
    let status = &outcome.components[0];
    assert!(
        !status.ready,
        "0/1 workloads cannot report ready: {status:?}"
    );
    assert_eq!(status.message.as_deref(), Some("0/1 workloads ready"));
    assert_eq!(phase(false, &outcome), "Progressing");

    let requests = requests.lock().expect("requests poisoned");
    assert!(requests.iter().any(|r| r.contains("instance%3Dtrino")));
    assert!(
        requests.iter().any(|r| r.contains("release%3Dtrino")),
        "the fallback label must be tried: {requests:?}"
    );
}

#[tokio::test]
async fn a_workload_with_fewer_ready_replicas_than_it_wants_is_not_ready() {
    // One of two replicas is ready: the desired count comes from `spec.replicas`.
    let (client, _requests) = mock_client(&deployment_list(1, 2), "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();

    let outcome = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&values),
        false,
        false,
        &[],
    )
    .await;

    let status = &outcome.components[0];
    assert!(!status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("0/1 workloads ready"));
}

#[tokio::test]
async fn ready_workloads_report_ready() {
    let helm = helm_stub();
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();

    let outcome = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&values),
        false,
        false,
        &[],
    )
    .await;

    let status = &outcome.components[0];
    assert!(status.ready, "{status:?}");
    assert_eq!(status.message.as_deref(), Some("1/1 workloads ready"));
    assert!(
        status.applied_hash.is_some(),
        "a successful apply records its fingerprint"
    );
    assert_eq!(phase(false, &outcome), "Ready");
}

#[tokio::test]
async fn an_unchanged_component_is_not_reapplied() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"deployed"}}"#);
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    let first = apply_plan(&ctx, "stardelt", &plan(), &overrides, false, false, &[]).await;
    assert!(first.components[0].ready, "{:?}", first.components[0]);
    assert_eq!(upgrades(&helm), 1);

    let second = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides,
        false,
        false,
        &first.components,
    )
    .await;

    assert_eq!(second.components[0].message.as_deref(), Some("unchanged"));
    assert!(second.components[0].ready);
    assert_eq!(
        second.components[0].applied_hash,
        first.components[0].applied_hash
    );
    assert_eq!(
        upgrades(&helm),
        1,
        "an unchanged component must not be re-upgraded"
    );
}

#[tokio::test]
async fn a_pending_upgrade_is_rolled_back_before_the_upgrade() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"pending-upgrade"}}"#);
    helm.reply(
            "history",
            r#"[{"revision":1,"status":"superseded","description":"managed by stardelt-operator"},
                {"revision":2,"status":"deployed","description":"managed by stardelt-operator"},
                {"revision":3,"status":"pending-upgrade","description":"managed by stardelt-operator"}]"#,
        );
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    let outcome = apply_plan(&ctx, "stardelt", &plan(), &overrides, false, false, &[]).await;

    let order = verbs(&helm);
    let rollback = order
        .iter()
        .position(|verb| verb == "rollback")
        .expect("a rollback");
    let upgrade = order
        .iter()
        .position(|verb| verb == "upgrade")
        .expect("an upgrade");
    assert!(rollback < upgrade, "rollback must come first: {order:?}");
    assert_eq!(
        helm.calls
            .lock()
            .expect("calls poisoned")
            .iter()
            .find(|call| call.args.first().map(String::as_str) == Some("rollback"))
            .expect("a rollback")
            .args,
        vec![
            "rollback".to_string(),
            "trino".to_string(),
            "2".to_string(),
            "--namespace".to_string(),
            "stardelt".to_string(),
            "--wait".to_string(),
            "--timeout".to_string(),
            "10m".to_string(),
        ]
    );
    assert!(
        outcome.components[0]
            .message
            .as_deref()
            .unwrap_or_default()
            .contains("rolled back to revision 2"),
        "the status says what happened: {:?}",
        outcome.components[0].message
    );
}

#[tokio::test]
async fn a_pending_install_with_nothing_deployed_is_uninstalled() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"pending-install"}}"#);
    helm.reply(
            "history",
            r#"[{"revision":1,"status":"pending-install","description":"managed by stardelt-operator"}]"#,
        );
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    apply_plan(&ctx, "stardelt", &plan(), &overrides, false, false, &[]).await;

    let order = verbs(&helm);
    assert!(order.iter().any(|verb| verb == "uninstall"), "{order:?}");
    assert!(!order.iter().any(|verb| verb == "rollback"), "{order:?}");
}

#[tokio::test]
async fn a_deployed_release_is_never_rolled_back() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"deployed"}}"#);
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    apply_plan(&ctx, "stardelt", &plan(), &overrides, false, false, &[]).await;
    assert!(!verbs(&helm).iter().any(|verb| verb == "rollback"));
}

#[tokio::test]
async fn a_dry_run_does_not_recover_a_pending_release() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"pending-upgrade"}}"#);
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    apply_plan(&ctx, "stardelt", &plan(), &overrides, true, false, &[]).await;
    let order = verbs(&helm);
    assert!(!order.iter().any(|verb| verb == "rollback"), "{order:?}");
    assert!(!order.iter().any(|verb| verb == "uninstall"), "{order:?}");
}

#[tokio::test]
async fn changed_values_reapply() {
    let helm = helm_stub();
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let before = overrides(1);
    let after = overrides(3);

    let first = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&before),
        false,
        false,
        &[],
    )
    .await;
    let second = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&after),
        false,
        false,
        &first.components,
    )
    .await;

    assert_ne!(
        first.components[0].applied_hash, second.components[0].applied_hash,
        "the fingerprint follows the values"
    );
    assert_eq!(upgrades(&helm), 2, "a changed component is re-applied");
}

#[tokio::test]
async fn a_failed_release_reapplies_even_when_unchanged() {
    let helm = helm_stub();
    helm.reply("status", r#"{"info":{"status":"deployed"}}"#);
    let (client, _requests) = mock_client(&deployment_list(2, 2), "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let overrides = overrides_context(&values);

    let first = apply_plan(&ctx, "stardelt", &plan(), &overrides, false, false, &[]).await;
    assert_eq!(upgrades(&helm), 1);

    helm.reply("status", r#"{"info":{"status":"failed"}}"#);
    let second = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides,
        false,
        false,
        &first.components,
    )
    .await;

    assert_eq!(
        second.components[0].applied_hash, first.components[0].applied_hash,
        "the fingerprint is unchanged…"
    );
    assert_eq!(
        upgrades(&helm),
        2,
        "…but a release that is not deployed is re-applied"
    );
}

#[tokio::test]
async fn dry_runs_always_plan() {
    let helm = helm_stub();
    let (client, _requests) = mock_client("[]", "[]");
    let ctx = Context::new(client, helm.clone());
    let values = ComponentValues::default();
    let previous = vec![ComponentStatus {
        name: "trino".into(),
        ready: true,
        message: None,
        applied_hash: Some("a-hash-from-an-earlier-pass".into()),
    }];

    let outcome = apply_plan(
        &ctx,
        "stardelt",
        &plan(),
        &overrides_context(&values),
        true,
        false,
        &previous,
    )
    .await;

    assert_eq!(
        outcome.components[0].message.as_deref(),
        Some("planned (dry-run, profile=starter)")
    );
    assert!(!outcome.components[0].ready);
    assert!(outcome.components[0].applied_hash.is_none());

    let calls = helm.calls.lock().expect("calls poisoned");
    assert!(
        calls.iter().any(
            |call| call.args.first().map(String::as_str) == Some("upgrade")
                && call.args.contains(&"--dry-run".to_string())
        ),
        "a dry run renders the plan every time"
    );
    assert!(
        !calls
            .iter()
            .any(|call| call.args.first().map(String::as_str) == Some("status")),
        "a dry run does not consult the release"
    );
}

fn prev(status: &str, time: &str) -> Condition {
    Condition {
        type_: "Ready".into(),
        status: status.into(),
        reason: None,
        message: None,
        last_transition_time: Some(time.into()),
        observed_generation: None,
    }
}

fn component(name: &str, ready: bool, message: Option<&str>) -> ComponentStatus {
    ComponentStatus {
        name: name.into(),
        ready,
        message: message.map(str::to_string),
        applied_hash: None,
    }
}

#[test]
fn pillars_condition_is_none_without_a_pillar() {
    assert!(pillars_condition(&[], None, Some(1), "2026-01-01T00:00:00Z").is_none());
}

#[test]
fn pillars_condition_is_true_when_every_pillar_is_ready() {
    let pillars = vec![
        component("superset", true, None),
        component("airflow", true, None),
    ];
    let condition =
        pillars_condition(&pillars, None, Some(1), "2026-01-01T00:00:00Z").expect("a condition");
    assert_eq!(condition.type_, "PillarsReady");
    assert_eq!(condition.status, "True");
    assert_eq!(condition.reason.as_deref(), Some("AllReady"));
}

#[test]
fn pillars_condition_names_a_failing_pillar() {
    let pillars = vec![
        component("superset", false, Some("hook superset-init-db failed")),
        component("airflow", true, None),
    ];
    let condition =
        pillars_condition(&pillars, None, Some(1), "2026-01-01T00:00:00Z").expect("a condition");
    assert_eq!(condition.status, "False");
    assert_eq!(condition.reason.as_deref(), Some("PillarNotReady"));
    let message = condition.message.unwrap();
    assert!(message.contains("1 of 2"), "{message}");
    assert!(
        message.contains("superset: hook superset-init-db failed"),
        "{message}"
    );
}

#[test]
fn a_failing_ingress_row_holds_the_platform_off_ready() {
    let status = platform_status_of(
        vec![
            component("trino", true, None),
            component(
                "ingress",
                false,
                Some(
                    "nothing to publish: ingress needs baseDomain and an application that has a host",
                ),
            ),
        ],
        vec![],
    );
    assert_eq!(status.phase, "Progressing");
    let ready = status
        .conditions
        .iter()
        .find(|c| c.type_ == "Ready")
        .expect("a Ready condition");
    assert_eq!(ready.status, "False");
    assert_eq!(ready.reason.as_deref(), Some("Progressing"));
    let message = ready.message.as_deref().expect("a waiting message");
    assert!(message.contains("ingress: nothing to publish"), "{message}");
}

#[test]
fn a_failing_pillar_stays_pillarsready_only() {
    let status = platform_status_of(
        vec![component("trino", true, None)],
        vec![component(
            "superset",
            false,
            Some("hook superset-init-db failed"),
        )],
    );
    assert_eq!(status.phase, "Ready");
    let ready = status
        .conditions
        .iter()
        .find(|c| c.type_ == "Ready")
        .expect("a Ready condition");
    assert_eq!(ready.status, "True");
    let pillars = status
        .conditions
        .iter()
        .find(|c| c.type_ == "PillarsReady")
        .expect("a PillarsReady condition");
    assert_eq!(pillars.status, "False");
    assert_eq!(status.components.len(), 2, "the pillar is still reported");
    assert_eq!(status.components[1].name, "superset");
}

/// #62: an old profile name adds a `ProfileDeprecated` condition naming the new word; a new name
/// adds none, and the condition keeps its `lastTransitionTime` across reconciles.
#[test]
fn an_old_profile_name_carries_a_deprecation_condition() {
    let status_for = |profile: &str, previous: Option<Condition>| {
        let mut instance: PlatformInstance = serde_json::from_value(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster", "generation": 3 },
            "spec": { "dryRun": false, "profile": profile }
        }))
        .expect("deserialize PlatformInstance");
        if let Some(condition) = previous {
            instance.status = Some(PlatformInstanceStatus {
                phase: "Ready".into(),
                conditions: vec![condition],
                observed_generation: Some(3),
                components: vec![],
            });
        }
        let core = PlanOutcome {
            components: vec![],
            values_resolved: true,
        };
        platform_status(&instance, &core, false, &[], "2026-01-01T00:00:00Z")
    };
    for name in ["starter", "enterprise"] {
        assert!(
            !status_for(name, None)
                .conditions
                .iter()
                .any(|c| c.type_ == "ProfileDeprecated"),
            "a new name {name} carries no ProfileDeprecated"
        );
    }
    for (name, word) in [
        ("demo", "starter"),
        ("full", "enterprise"),
        ("airgap", "enterprise"),
    ] {
        let current = status_for(name, None);
        let condition = current
            .conditions
            .iter()
            .find(|c| c.type_ == "ProfileDeprecated")
            .unwrap_or_else(|| panic!("{name} carries a ProfileDeprecated condition"));
        assert_eq!(condition.status, "True");
        assert_eq!(condition.reason.as_deref(), Some("DeprecatedName"));
        let message = condition.message.as_deref().expect("a message");
        assert!(message.contains(word), "{name}: {message}");
        let kept = status_for(
            name,
            Some(Condition {
                type_: "ProfileDeprecated".into(),
                status: "True".into(),
                reason: Some("DeprecatedName".into()),
                message: condition.message.clone(),
                last_transition_time: Some("2025-12-01T00:00:00Z".into()),
                observed_generation: Some(3),
            }),
        );
        assert_eq!(
            kept.conditions
                .iter()
                .find(|c| c.type_ == "ProfileDeprecated")
                .and_then(|c| c.last_transition_time.as_deref()),
            Some("2025-12-01T00:00:00Z"),
            "{name}: lastTransitionTime stays put while nothing changes"
        );
    }
}

/// The `#62` layer conditions for an instance built from JSON, with no previous status.
fn plugs_of(
    profile: &str,
    identity: serde_json::Value,
    secrets: serde_json::Value,
    monitoring: serde_json::Value,
) -> Vec<Condition> {
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 3 },
        "spec": {
            "dryRun": false,
            "profile": profile,
            "identity": identity,
            "secrets": secrets,
            "monitoring": monitoring
        }
    }))
    .expect("deserialize PlatformInstance");
    plugs_conditions(
        &instance.spec,
        &[],
        instance.metadata.generation,
        "2026-01-01T00:00:00Z",
    )
}

fn plugged(conditions: &[Condition], type_: &str) -> Condition {
    conditions
        .iter()
        .find(|c| c.type_ == type_)
        .unwrap_or_else(|| panic!("a {type_} condition"))
        .clone()
}

#[test]
fn plugs_conditions_of_a_starter_profile_are_empty() {
    assert!(plugs_of("starter", json!({}), json!({}), json!({ "enabled": true })).is_empty());
}

#[test]
fn an_enterprise_profile_with_both_plugs_is_plugged() {
    let conditions = plugs_of(
        "enterprise",
        json!({ "mode": "external" }),
        json!({ "mode": "external", "external": { "provider": { "vault": {} } } }),
        json!({ "enabled": true, "labels": { "release": "kube-prometheus-stack" } }),
    );
    assert_eq!(conditions.len(), 3);
    let identity = plugged(&conditions, "IdentityPlugged");
    assert_eq!(identity.status, "True");
    assert_eq!(identity.reason.as_deref(), Some("ExternalProvider"));
    let secrets = plugged(&conditions, "SecretsPlugged");
    assert_eq!(secrets.status, "True");
    assert_eq!(secrets.reason.as_deref(), Some("ExternalStore"));
    let monitoring = plugged(&conditions, "MonitoringPlugged");
    assert_eq!(monitoring.status, "True");
    assert_eq!(monitoring.reason.as_deref(), Some("CustomerPrometheus"));
}

#[test]
fn an_enterprise_profile_that_keeps_its_own_idp_says_so() {
    let conditions = plugs_of(
        "enterprise",
        json!({ "mode": "platform" }),
        json!({ "mode": "external", "external": { "provider": { "vault": {} } } }),
        json!({ "enabled": true }),
    );
    let identity = plugged(&conditions, "IdentityPlugged");
    assert_eq!(identity.status, "False");
    assert_eq!(identity.reason.as_deref(), Some("NotExternal"));
    let message = identity.message.as_deref().unwrap_or_default();
    assert!(
        message.contains("spec.identity.mode: external"),
        "{message}"
    );
    assert_eq!(
        plugged(&conditions, "SecretsPlugged").status,
        "True",
        "SecretsPlugged follows the secrets field"
    );
}

#[test]
fn an_enterprise_profile_without_an_external_secret_store_says_so() {
    let conditions = plugs_of(
        "enterprise",
        json!({}),
        json!({ "mode": "none" }),
        json!({ "enabled": true }),
    );
    let secrets = plugged(&conditions, "SecretsPlugged");
    assert_eq!(secrets.status, "False");
    assert_eq!(secrets.reason.as_deref(), Some("NotExternal"));
    let message = secrets.message.as_deref().unwrap_or_default();
    assert!(message.contains("spec.secrets.mode: external"), "{message}");
}

#[test]
fn an_enterprise_profile_without_monitoring_says_so() {
    let conditions = plugs_of(
        "enterprise",
        json!({ "mode": "external" }),
        json!({ "mode": "external", "external": { "provider": { "vault": {} } } }),
        json!({}),
    );
    let monitoring = plugged(&conditions, "MonitoringPlugged");
    assert_eq!(monitoring.status, "False");
    assert_eq!(monitoring.reason.as_deref(), Some("NotEnabled"));
    let message = monitoring.message.as_deref().unwrap_or_default();
    assert!(
        message.contains("spec.monitoring.enabled: true"),
        "{message}"
    );
}

#[test]
fn an_enterprise_profile_without_its_plugs_is_in_the_platform_status() {
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 3 },
        "spec": { "dryRun": false, "profile": "enterprise" }
    }))
    .expect("deserialize PlatformInstance");
    let core = PlanOutcome {
        components: vec![],
        values_resolved: true,
    };
    let status = platform_status(&instance, &core, false, &[], "2026-01-01T00:00:00Z");
    assert_eq!(
        plugged(&status.conditions, "IdentityPlugged").status,
        "False"
    );
    assert_eq!(
        plugged(&status.conditions, "SecretsPlugged").status,
        "False"
    );
    assert_eq!(
        plugged(&status.conditions, "MonitoringPlugged").status,
        "False"
    );
}

/// `platform_status` for a non-dry-run instance with `core` and `pillars` as they were applied.
fn platform_status_of(
    core: Vec<ComponentStatus>,
    pillars: Vec<ComponentStatus>,
) -> PlatformInstanceStatus {
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 3 },
        "spec": { "dryRun": false }
    }))
    .expect("deserialize PlatformInstance");
    let core = PlanOutcome {
        components: core,
        values_resolved: true,
    };
    platform_status(&instance, &core, false, &pillars, "2026-01-01T00:00:00Z")
}

#[test]
fn ready_condition_true_only_for_ready() {
    assert_eq!(
        ready_condition("Ready", None, None, "t", None).status,
        "True"
    );
    for phase in ["Planned", "Degraded", "Failed"] {
        assert_eq!(
            ready_condition(phase, None, None, "t", None).status,
            "False"
        );
    }
}

#[test]
fn ready_condition_keeps_time_when_unchanged() {
    let p = prev("True", "old");
    let c = ready_condition("Ready", Some(3), Some(&p), "new", None);
    assert_eq!(c.last_transition_time.as_deref(), Some("old"));
    assert_eq!(c.observed_generation, Some(3));
}

#[test]
fn ready_condition_moves_time_on_flip() {
    let p = prev("True", "old");
    let c = ready_condition("Degraded", None, Some(&p), "new", None);
    assert_eq!(c.status, "False");
    assert_eq!(c.last_transition_time.as_deref(), Some("new"));
}

#[test]
fn the_ready_message_names_the_waiting_components() {
    let component = |name: &str, ready: bool, message: Option<&str>| ComponentStatus {
        name: name.into(),
        ready,
        message: message.map(Into::into),
        applied_hash: None,
    };
    let outcome = PlanOutcome {
        values_resolved: true,
        components: vec![
            component("lakekeeper", true, None),
            component(
                "keycloak",
                false,
                Some("waiting for the Deployment to become ready"),
            ),
            component("trino", false, Some("release failed")),
            component("superset", false, None),
            component("airflow", false, Some("pods crash-looping")),
        ],
    };
    let message = waiting_message(&outcome).expect("four components are waiting");
    assert!(
        message.starts_with("waiting for 4 of 5 components — "),
        "{message}"
    );
    assert!(message.contains("keycloak: waiting for the Deployment to become ready"));
    assert!(message.contains("trino: release failed"));
    assert!(message.contains("superset: not ready"));
    assert!(message.ends_with(" (+1 more)"), "{message}");
    assert!(!message.contains("airflow"), "{message}");

    let ready = PlanOutcome {
        values_resolved: true,
        components: vec![component("lakekeeper", true, None)],
    };
    assert_eq!(waiting_message(&ready), None);
}

#[test]
fn a_new_catalog_waits_for_the_permission_store() {
    assert!(!catalog_may_apply(false, false));
    assert!(catalog_may_apply(false, true));
    assert!(
        catalog_may_apply(true, false),
        "a Ready catalog keeps reconciling"
    );
    assert!(catalog_may_apply(true, true));
}

#[test]
fn a_release_waits_for_what_it_reads() {
    assert!(!release_ready("lakekeeper", false, true, true));
    assert!(!release_ready("lakekeeper", true, false, false));
    assert!(release_ready("lakekeeper", true, true, false));
    assert!(!release_ready("openfga", true, false, true));
    assert!(!release_ready("trino", true, true, false));
    assert!(release_ready("trino", false, false, true));
    assert!(release_ready("seaweedfs", false, false, false));
}

/// One request recorded by [`status_mock_client`] or [`deletion_mock_client`].
#[derive(Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    query: String,
    body: String,
}

/// One `Lakehouse` for a `LakehouseList` answer, created at `created`.
fn lakehouse_item(name: &str, created: &str) -> serde_json::Value {
    json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": {
            "name": name,
            "namespace": "stardelt",
            "creationTimestamp": created,
            "generation": 1
        },
        "spec": {}
    })
}

/// A kube client that answers the requests a reconciler makes before it
/// patches a status: namespace reads return a Namespace, `GET …/lakehouses`
/// returns a `LakehouseList` with `lakehouses` as its items, status patches
/// echo a minimal document of the right kind. Every request is recorded, so
/// a test can inspect the status the reconciler wrote.
fn status_mock_client(lakehouses: serde_json::Value) -> (Client, Arc<Mutex<Vec<RecordedRequest>>>) {
    status_mock_client_with_cronjob_errors(lakehouses, std::collections::BTreeMap::new())
}

/// Like [`status_mock_client`], but the named CronJobs answer with the given HTTP status
/// and a Kubernetes `Status` failure document instead of 200.
fn status_mock_client_with_cronjob_errors(
    lakehouses: serde_json::Value,
    cronjob_errors: std::collections::BTreeMap<String, u16>,
) -> (Client, Arc<Mutex<Vec<RecordedRequest>>>) {
    let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::default();
    let recorder = requests.clone();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let lakehouses = lakehouses.clone();
        let cronjob_errors = cronjob_errors.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            recorder
                .lock()
                .expect("requests poisoned")
                .push(RecordedRequest {
                    method: method.clone(),
                    path: path.clone(),
                    query,
                    body: String::from_utf8_lossy(&body).to_string(),
                });
            let mut status_code = http::StatusCode::OK;
            let document = if method == "GET" && path.contains("lakehouses") {
                json!({
                    "apiVersion": "stardelt.io/v1alpha1",
                    "kind": "LakehouseList",
                    "metadata": { "resourceVersion": "1" },
                    "items": lakehouses
                })
            } else if method == "PATCH" && path.contains("lakehouses") {
                json!({
                    "apiVersion": "stardelt.io/v1alpha1",
                    "kind": "Lakehouse",
                    "metadata": { "name": "main", "namespace": "stardelt" },
                    "spec": {}
                })
            } else if path.contains("/deployments/") || path.contains("/statefulsets/") {
                let kind = if path.contains("/deployments/") {
                    "Deployment"
                } else {
                    "StatefulSet"
                };
                let name = path.rsplit('/').next().unwrap_or_default();
                json!({
                    "apiVersion": "apps/v1",
                    "kind": kind,
                    "metadata": { "name": name, "namespace": "stardelt" },
                    "spec": {
                        "replicas": 1,
                        "selector": { "matchLabels": { "app": name } },
                        "template": {
                            "metadata": { "labels": { "app": name } },
                            "spec": { "containers": [{ "name": "main", "image": "busybox" }] }
                        }
                    }
                })
            } else if path.contains("/clusters/") {
                let name = path.rsplit('/').next().unwrap_or_default();
                json!({
                    "apiVersion": "postgresql.cnpg.io/v1",
                    "kind": "Cluster",
                    "metadata": { "name": name, "namespace": "stardelt" }
                })
            } else if path.contains("/cronjobs/") {
                let name = path.rsplit('/').next().unwrap_or_default();
                if let Some(&code) = cronjob_errors.get(name) {
                    status_code = http::StatusCode::from_u16(code).expect("valid status code");
                    json!({
                        "apiVersion": "v1",
                        "kind": "Status",
                        "status": "Failure",
                        "reason": if code == 404 { "NotFound" } else { "InternalError" },
                        "message": format!("CronJob {name} failed"),
                        "code": code
                    })
                } else {
                    json!({
                        "apiVersion": "batch/v1",
                        "kind": "CronJob",
                        "metadata": { "name": name, "namespace": "stardelt" },
                        "spec": {
                            "schedule": "0 0 * * *",
                            "suspend": false,
                            "jobTemplate": {
                                "metadata": {},
                                "spec": {
                                    "template": {
                                        "metadata": {},
                                        "spec": {
                                            "restartPolicy": "Never",
                                            "containers": [{ "name": "main", "image": "busybox" }]
                                        }
                                    }
                                }
                            }
                        }
                    })
                }
            } else if method == "DELETE" {
                json!({
                    "apiVersion": "v1",
                    "kind": "Status",
                    "metadata": {},
                    "status": "Success"
                })
            } else if method == "PATCH" {
                json!({
                    "apiVersion": "stardelt.io/v1alpha1",
                    "kind": "PlatformInstance",
                    "metadata": { "name": "cluster" },
                    "spec": {}
                })
            } else {
                json!({
                    "apiVersion": "v1",
                    "kind": "Namespace",
                    "metadata": { "name": "stardelt" }
                })
            };
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status_code)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(
                        serde_json::to_vec(&document).expect("mock document"),
                    ))
                    .expect("valid mock response"),
            )
        }
    });
    (Client::new(service, "stardelt"), requests)
}

/// The `status` object of the last PATCH whose path contains `marker`.
fn patched_status(requests: &Arc<Mutex<Vec<RecordedRequest>>>, marker: &str) -> serde_json::Value {
    let requests = requests.lock().expect("requests poisoned");
    let patch = requests
        .iter()
        .rev()
        .find(|r| r.method == "PATCH" && r.path.contains(marker))
        .unwrap_or_else(|| {
            let paths: Vec<&str> = requests.iter().map(|r| r.path.as_str()).collect();
            panic!("no status patch for {marker}: {paths:?}")
        });
    let body: serde_json::Value = serde_json::from_str(&patch.body).expect("patch body is JSON");
    body["status"].clone()
}

/// Every PATCH body recorded, oldest first.
fn patch_bodies(requests: &Arc<Mutex<Vec<RecordedRequest>>>) -> Vec<serde_json::Value> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|r| r.method == "PATCH")
        .map(|r| serde_json::from_str(&r.body).expect("patch body is JSON"))
        .collect()
}

/// Every PATCH body whose path contains `marker`, oldest first.
fn patches_to(requests: &Arc<Mutex<Vec<RecordedRequest>>>, marker: &str) -> Vec<serde_json::Value> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|r| r.method == "PATCH" && r.path.contains(marker))
        .map(|r| serde_json::from_str(&r.body).expect("patch body is JSON"))
        .collect()
}

/// The `metadata.finalizers` lists of every finalizer patch, in order.
fn patched_finalizers(requests: &Arc<Mutex<Vec<RecordedRequest>>>) -> Vec<Vec<String>> {
    patch_bodies(requests)
        .iter()
        .filter_map(|body| body["metadata"]["finalizers"].as_array())
        .map(|list| {
            list.iter()
                .map(|item| item.as_str().expect("a finalizer is a string").to_string())
                .collect()
        })
        .collect()
}

/// The release names of every `helm uninstall`, in call order.
fn uninstalled(helm: &RecordingRunner) -> Vec<String> {
    helm.calls
        .lock()
        .expect("calls poisoned")
        .iter()
        .filter(|call| call.args.first().map(String::as_str) == Some("uninstall"))
        .map(|call| call.args[1].clone())
        .collect()
}

/// The paths of every `DELETE`, in call order.
fn deleted(requests: &Arc<Mutex<Vec<RecordedRequest>>>) -> Vec<String> {
    requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|request| request.method == "DELETE")
        .map(|request| request.path.clone())
        .collect()
}

/// A kube client for the deletion tests. The PVC list returns exactly
/// `pvcs`; deleting a name in `missing` answers `404` and one in `failed`
/// answers `500`; every other delete succeeds. Requests are recorded in
/// order, so a test can check that deletes happen before the finalizer
/// patch.
fn deletion_mock_client(
    pvcs: &[&str],
    missing: &[&str],
    failed: &[&str],
) -> (Client, Arc<Mutex<Vec<RecordedRequest>>>) {
    let requests: Arc<Mutex<Vec<RecordedRequest>>> = Arc::default();
    let recorder = requests.clone();
    let pvcs: Vec<String> = pvcs.iter().map(|name| name.to_string()).collect();
    let missing: Vec<String> = missing.iter().map(|name| name.to_string()).collect();
    let failed: Vec<String> = failed.iter().map(|name| name.to_string()).collect();
    let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
        let recorder = recorder.clone();
        let pvcs = pvcs.clone();
        let missing = missing.clone();
        let failed = failed.clone();
        let method = request.method().to_string();
        let path = request.uri().path().to_string();
        let query = request.uri().query().unwrap_or_default().to_string();
        let name = path.rsplit('/').next().unwrap_or_default().to_string();
        let failure = if method == "DELETE" && failed.contains(&name) {
            Some((500, "InternalError"))
        } else if method == "DELETE" && missing.contains(&name) {
            Some((404, "NotFound"))
        } else {
            None
        };
        let document = if method == "GET" && path.ends_with("persistentvolumeclaims") {
            json!({
                "apiVersion": "v1",
                "kind": "PersistentVolumeClaimList",
                "metadata": { "resourceVersion": "1" },
                "items": pvcs.iter().map(|name| json!({
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": { "name": name, "namespace": "stardelt" }
                })).collect::<Vec<_>>()
            })
        } else if let Some((code, reason)) = failure {
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "metadata": {},
                "status": "Failure",
                "message": reason,
                "reason": reason,
                "code": code
            })
        } else if method == "DELETE" {
            json!({
                "apiVersion": "v1",
                "kind": "Status",
                "metadata": {},
                "status": "Success"
            })
        } else if method == "PATCH" {
            json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Lakehouse",
                "metadata": { "name": "main", "namespace": "stardelt" },
                "spec": {}
            })
        } else {
            json!({
                "apiVersion": "v1",
                "kind": "Namespace",
                "metadata": { "name": "stardelt" }
            })
        };
        let status = failure.map_or(200, |(code, _)| code);
        async move {
            let body = request
                .into_body()
                .collect_bytes()
                .await
                .expect("mock body");
            recorder
                .lock()
                .expect("requests poisoned")
                .push(RecordedRequest {
                    method,
                    path,
                    query,
                    body: String::from_utf8_lossy(&body).to_string(),
                });
            Ok::<_, std::convert::Infallible>(
                http::Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(kube::client::Body::from(
                        serde_json::to_vec(&document).expect("mock document"),
                    ))
                    .expect("valid mock response"),
            )
        }
    });
    (Client::new(service, "stardelt"), requests)
}

/// A `Lakehouse` the API server is deleting: it carries the operator's
/// finalizer and no longer accepts spec changes.
fn deleting_lakehouse(spec: serde_json::Value) -> Lakehouse {
    serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": {
            "name": "main",
            "namespace": "stardelt",
            "generation": 2,
            "deletionTimestamp": "2026-01-02T00:00:00Z",
            "finalizers": [LAKEHOUSE_FINALIZER]
        },
        "spec": spec
    }))
    .expect("deserialize Lakehouse")
}

/// A helm double whose releases carry the owner marker.
fn owned_helm() -> Arc<RecordingRunner> {
    let helm = Arc::new(RecordingRunner::default());
    helm.reply(
        "history",
        format!(r#"[{{"revision":1,"description":"{OWNER_MARKER}"}}]"#),
    );
    helm
}

#[tokio::test]
async fn lakehouse_status_carries_ready_and_observed_generation() {
    // The single-Lakehouse case: the only sibling is this one.
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 7 },
        "spec": {},
        "status": {
            "phase": "Planned",
            "observedGeneration": 6,
            "conditions": [{
                "type": "Ready",
                "status": "False",
                "reason": "Planned",
                "lastTransitionTime": "old"
            }]
        }
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    assert_eq!(status["phase"], json!("Planned"));
    assert_eq!(status["observedGeneration"], json!(7));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Planned"));
    assert_eq!(ready["observedGeneration"], json!(7));
    assert_eq!(
        ready["lastTransitionTime"],
        json!("old"),
        "an unchanged Ready keeps its transition time"
    );
}

#[test]
fn an_enterprise_lakehouse_with_byo_s3_reports_storage_plugged() {
    let spec: crate::crd::LakehouseSpec = serde_json::from_value(json!({
        "profile": "enterprise",
        "storage": { "implementation": "byoS3" }
    }))
    .expect("deserialize LakehouseSpec");
    let condition = storage_plug_condition(&spec, &[], Some(7), "t").expect("a condition");
    assert_eq!(condition.type_, "StoragePlugged");
    assert_eq!(condition.status, "True");
    assert_eq!(condition.reason.as_deref(), Some("ByoS3"));
    assert!(
        condition
            .message
            .as_deref()
            .is_some_and(|m| m.contains("spec.storage.implementation: byoS3"))
    );
}

#[test]
fn an_enterprise_lakehouse_with_starter_storage_says_so() {
    let spec: crate::crd::LakehouseSpec = serde_json::from_value(json!({
        "profile": "enterprise",
        "storage": { "implementation": "seaweedfs" }
    }))
    .expect("deserialize LakehouseSpec");
    let condition = storage_plug_condition(&spec, &[], Some(7), "t").expect("a condition");
    assert_eq!(condition.status, "False");
    assert_eq!(condition.reason.as_deref(), Some("StarterStorage"));
    assert!(
        condition
            .message
            .as_deref()
            .is_some_and(|m| m.contains("would install its own SeaweedFS"))
    );
}

#[test]
fn a_starter_lakehouse_reports_no_storage_condition() {
    let spec: crate::crd::LakehouseSpec =
        serde_json::from_value(json!({ "profile": "starter" })).expect("deserialize LakehouseSpec");
    assert!(storage_plug_condition(&spec, &[], Some(7), "t").is_none());
}

#[tokio::test]
async fn an_enterprise_lakehouse_status_carries_storage_plugged() {
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 7 },
        "spec": {
            "profile": "enterprise",
            "storage": { "implementation": "byoS3" }
        }
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    let storage = status["conditions"]
        .as_array()
        .expect("conditions")
        .iter()
        .find(|c| c["type"] == json!("StoragePlugged"))
        .expect("a StoragePlugged condition");
    assert_eq!(storage["status"], json!("True"));
    assert_eq!(storage["reason"], json!("ByoS3"));
    assert_eq!(storage["observedGeneration"], json!(7));
}

#[tokio::test]
async fn lakehouse_status_ends_with_the_discovery_component() {
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 1 },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    let components = status["components"].as_array().expect("components");
    let last = components.last().expect("at least one component");
    assert_eq!(last["name"], json!("discovery"));
    assert_eq!(last["ready"], json!(false));
    assert_eq!(last["message"], json!("planned (dry-run)"));
    assert_eq!(
        components[components.len() - 2]["name"],
        json!("lakekeeper-bootstrap"),
        "discovery is published after the bootstrap"
    );
}

#[tokio::test]
async fn lakehouse_status_lists_the_notebooks_bucket_before_the_bootstrap() {
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 1 },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    let names: Vec<&str> = status["components"]
        .as_array()
        .expect("components")
        .iter()
        .map(|c| c["name"].as_str().expect("a name"))
        .collect();
    let bucket = names
        .iter()
        .position(|n| *n == "notebooks-bucket")
        .expect("the bucket step");
    let volumes = names
        .iter()
        .position(|n| *n == "volumes-bucket")
        .expect("the volumes bucket step");
    let archive = names
        .iter()
        .position(|n| *n == "object-store-archive")
        .expect("the archive step");
    let bootstrap = names
        .iter()
        .position(|n| *n == "lakekeeper-bootstrap")
        .expect("the bootstrap");
    let policy = names
        .iter()
        .position(|n| *n == "lakekeeper-network-policy")
        .expect("the network policy step");
    let openfga_policy = names
        .iter()
        .position(|n| *n == "openfga-network-policy")
        .expect("the openfga network policy step");
    let lakekeeper_pg_policy = names
        .iter()
        .position(|n| *n == "lakekeeper-pg-network-policy")
        .expect("the lakekeeper Postgres ingress policy step");
    let openfga_pg_policy = names
        .iter()
        .position(|n| *n == "openfga-pg-network-policy")
        .expect("the OpenFGA Postgres ingress policy step");
    let seaweedfs_policy = names
        .iter()
        .position(|n| *n == "seaweedfs-network-policy")
        .expect("the object store's network policy step");
    let seaweedfs_s3_policy = names
        .iter()
        .position(|n| *n == "seaweedfs-s3-network-policy")
        .expect("the S3 gateway's network policy step");
    let notebook_egress = names
        .iter()
        .position(|n| *n == "pipeline-notebook-egress")
        .expect("the notebook egress policy step");
    let notebook_public_egress = names
        .iter()
        .position(|n| *n == "notebook-public-egress")
        .expect("the notebook public egress policy step");
    assert!(bucket < archive);
    assert!(volumes < bootstrap);
    assert_eq!(archive + 1, policy, "{names:?}");
    assert_eq!(policy + 1, openfga_policy, "{names:?}");
    assert_eq!(openfga_policy + 1, lakekeeper_pg_policy, "{names:?}");
    assert_eq!(lakekeeper_pg_policy + 1, openfga_pg_policy, "{names:?}");
    assert_eq!(openfga_pg_policy + 1, seaweedfs_policy, "{names:?}");
    assert_eq!(seaweedfs_policy + 1, seaweedfs_s3_policy, "{names:?}");
    assert_eq!(seaweedfs_s3_policy + 1, notebook_egress, "{names:?}");
    assert_eq!(notebook_egress + 1, notebook_public_egress, "{names:?}");
    assert_eq!(notebook_public_egress + 1, bootstrap, "{names:?}");
}

#[tokio::test]
async fn a_second_lakehouse_is_blocked_and_applies_nothing() {
    // `main` is older than `scratch-two`, so reconciling the newer one must
    // report Blocked instead of planning.
    let (client, requests) = status_mock_client(json!([
        lakehouse_item("main", "2026-01-01T00:00:00Z"),
        lakehouse_item("scratch-two", "2026-01-02T00:00:00Z"),
    ]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "scratch-two", "namespace": "stardelt", "generation": 3 },
        "spec": { "profile": "demo", "dryRun": true }
    }))
    .expect("deserialize Lakehouse");

    let action = reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    assert_eq!(
        action,
        Action::requeue(Duration::from_secs(30)),
        "a blocked Lakehouse checks back in case the older peer disappears"
    );
    let status = patched_status(&requests, "lakehouses");
    assert_eq!(status["phase"], json!("Blocked"));
    assert_eq!(status["observedGeneration"], json!(3));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Blocked"));
    let components = status["components"].as_array().expect("components");
    assert_eq!(components.len(), 1, "only the blocking reason is reported");
    assert_eq!(components[0]["name"], json!("lakehouse"));
    assert_eq!(components[0]["ready"], json!(false));
    assert_eq!(
        components[0]["message"],
        json!("one Lakehouse per namespace in v1alpha1: 'main' is older (decision D18)")
    );
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a blocked Lakehouse must not invoke helm"
    );
}

#[tokio::test]
async fn the_oldest_lakehouse_still_plans() {
    let (client, requests) = status_mock_client(json!([
        lakehouse_item("main", "2026-01-01T00:00:00Z"),
        lakehouse_item("scratch-two", "2026-01-02T00:00:00Z"),
    ]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 2 },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    assert_eq!(status["phase"], json!("Planned"));
    assert!(
        !helm.calls.lock().expect("calls poisoned").is_empty(),
        "the oldest Lakehouse still plans its releases"
    );
}

#[tokio::test]
async fn a_missing_finalizer_is_added_once_before_planning() {
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 1 },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    assert_eq!(
        patched_finalizers(&requests),
        vec![vec![LAKEHOUSE_FINALIZER.to_string()]],
        "the finalizer is added exactly once"
    );
}

#[tokio::test]
async fn a_present_finalizer_is_not_patched_again() {
    let (client, requests) =
        status_mock_client(json!([lakehouse_item("main", "2026-01-01T00:00:00Z")]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": {
            "name": "main",
            "namespace": "stardelt",
            "generation": 1,
            "finalizers": [LAKEHOUSE_FINALIZER]
        },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile Lakehouse");

    assert!(
        patched_finalizers(&requests).is_empty(),
        "a Lakehouse that already carries the finalizer is not patched again"
    );
}

#[tokio::test]
async fn retain_deletion_uninstalls_owned_releases_in_reverse_order() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(json!({ "dryRun": false }))),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert_eq!(
        uninstalled(&helm),
        vec![
            "trino".to_string(),
            "lakekeeper".to_string(),
            "openfga".to_string(),
            "seaweedfs".to_string()
        ],
        "deletion runs the plan in reverse: query, catalog, storage"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is removed after the last release"
    );

    let requests = requests.lock().expect("requests poisoned");
    assert!(
        !requests.iter().any(|r| r.method == "DELETE"),
        "Retain deletes nothing: {requests:?}"
    );
    assert!(
        !requests
            .iter()
            .any(|r| r.path.contains("clusters") || r.path.contains("persistentvolumeclaims")),
        "the catalog Cluster and the PVCs stay: {requests:?}"
    );
}

#[tokio::test]
async fn dry_run_deletion_makes_no_helm_calls_and_removes_the_finalizer() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    // The default dryRun is true: nothing was ever applied to the cluster.
    let action = reconcile_lakehouse(Arc::new(deleting_lakehouse(json!({}))), ctx)
        .await
        .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a dry-run resource never touched the cluster"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is removed without uninstalling anything"
    );
}

#[tokio::test]
async fn a_foreign_release_is_never_uninstalled() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = Arc::new(RecordingRunner::default());
    helm.reply(
        "history",
        r#"[{"revision":1,"description":"Install complete"}]"#,
    );
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(json!({ "dryRun": false }))),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert!(
        uninstalled(&helm).is_empty(),
        "a release without the owner marker is left alone"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is still removed"
    );
}

#[tokio::test]
async fn an_uninstall_error_keeps_the_finalizer() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    helm.fail("uninstall", "helm uninstall failed: boom");
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(json!({ "dryRun": false }))),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(
        action,
        Action::requeue(Duration::from_secs(30)),
        "a failed uninstall is retried"
    );
    assert_eq!(
        uninstalled(&helm),
        vec!["trino".to_string()],
        "the reverse order stops at the first failure"
    );
    assert!(
        patched_finalizers(&requests).is_empty(),
        "the finalizer stays until every release is gone"
    );
}

/// A `PlatformInstance` the API server is deleting: it carries the operator's finalizer
/// and no longer accepts spec changes.
fn deleting_platform(spec: serde_json::Value) -> PlatformInstance {
    serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": {
            "name": "cluster",
            "generation": 2,
            "deletionTimestamp": "2026-01-02T00:00:00Z",
            "finalizers": [PLATFORM_FINALIZER]
        },
        "spec": spec
    }))
    .expect("deserialize PlatformInstance")
}

#[tokio::test]
async fn platform_deletion_uninstalls_owned_releases_in_reverse_order() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = deleting_platform(json!({
        "dryRun": false,
        "secrets": { "mode": "platform" },
        "pillars": { "notebooks": true, "pipelines": true, "dashboards": true }
    }));

    let action = reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("delete PlatformInstance");

    assert_eq!(action, Action::await_change());
    assert_eq!(
        uninstalled(&helm),
        vec![
            "superset".to_string(),
            "airflow".to_string(),
            "jupyterhub".to_string(),
            "openbao".to_string()
        ],
        "reverse plan order, and the shared controllers are skipped"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is removed once every release is gone"
    );
    // The cluster-scoped objects it created go with it; the shared guard policies and the
    // namespace (the data) stay for `make uninstall` (#2532).
    assert_eq!(
            deleted(&requests),
            vec![
                "/apis/rbac.authorization.k8s.io/v1/clusterroles/nova-agent-token-reviewer-stardelt".to_string(),
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/nova-agent-token-reviewer-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-stardelt-compute".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-stardelt-compute".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-stardelt-compute".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-stardelt-compute".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-pods-stardelt".to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-replicasets-stardelt".to_string(),
            ]
        );
    let requests = requests.lock().expect("requests poisoned");
    let last_delete = requests
        .iter()
        .rposition(|request| request.method == "DELETE")
        .expect("the cluster objects are deleted");
    let finalizer = requests
        .iter()
        .rposition(|request| {
            request.method == "PATCH"
                && request.path.contains("platforminstances")
                && request.body.contains("finalizers")
        })
        .expect("the finalizer is patched");
    assert!(
        last_delete < finalizer,
        "the finalizer is removed only after the cluster objects are gone"
    );
}

#[tokio::test]
async fn platform_deletion_keeps_the_finalizer_when_an_uninstall_fails() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    helm.fail("uninstall", "helm uninstall failed: boom");
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = deleting_platform(json!({
        "dryRun": false,
        "secrets": { "mode": "platform" },
        "pillars": { "notebooks": true, "pipelines": true, "dashboards": true }
    }));

    let action = reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("delete PlatformInstance");

    assert_eq!(action, Action::requeue(Duration::from_secs(30)));
    assert_eq!(
        uninstalled(&helm),
        vec!["superset".to_string()],
        "the reverse order stops at the first failure"
    );
    assert!(
        patched_finalizers(&requests).is_empty(),
        "the finalizer stays until every release is gone"
    );
}

#[tokio::test]
async fn a_foreign_platform_release_is_never_uninstalled() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = Arc::new(RecordingRunner::default());
    helm.reply(
        "history",
        r#"[{"revision":1,"description":"Install complete"}]"#,
    );
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = deleting_platform(json!({
        "dryRun": false,
        "secrets": { "mode": "platform" },
        "pillars": { "notebooks": true, "pipelines": true, "dashboards": true }
    }));

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("delete PlatformInstance");

    assert!(
        uninstalled(&helm).is_empty(),
        "a release the operator did not install is left alone"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "nothing of ours is installed, so the finalizer goes"
    );
}

#[tokio::test]
async fn dry_run_platform_deletion_makes_no_helm_calls_and_removes_the_finalizer() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    reconcile_platform(Arc::new(deleting_platform(json!({}))), ctx)
        .await
        .expect("delete a dry-run PlatformInstance");

    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a dry-run instance never applied anything, so nothing is uninstalled"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is removed without a Helm call"
    );
}

#[tokio::test]
async fn a_platform_reconcile_adds_the_deletion_finalizer() {
    let (client, requests) = status_mock_client(json!([]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 1 },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile PlatformInstance");

    assert!(
        patched_finalizers(&requests)
            .iter()
            .any(|list| list == &vec![PLATFORM_FINALIZER.to_string()]),
        "a live instance carries the deletion finalizer: {:?}",
        patched_finalizers(&requests)
    );
}

#[tokio::test]
async fn delete_deletion_uninstalls_then_removes_volumes_and_catalog() {
    let (client, requests) = deletion_mock_client(
        &[
            "data-seaweedfs-volume-0",
            "data-filer-seaweedfs-filer-0",
            "data-stardelt-seaweedfs-master-0",
        ],
        &[],
        &[],
    );
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(
            json!({ "dryRun": false, "deletionPolicy": "Delete" }),
        )),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert_eq!(
        uninstalled(&helm),
        vec![
            "trino".to_string(),
            "lakekeeper".to_string(),
            "openfga".to_string(),
            "seaweedfs".to_string()
        ],
        "the releases go first, in reverse plan order"
    );
    assert_eq!(
        deleted(&requests),
        vec![
            "/api/v1/namespaces/stardelt/persistentvolumeclaims/data-seaweedfs-volume-0"
                .to_string(),
            "/api/v1/namespaces/stardelt/persistentvolumeclaims/data-filer-seaweedfs-filer-0"
                .to_string(),
            "/api/v1/namespaces/stardelt/persistentvolumeclaims/data-stardelt-seaweedfs-master-0"
                .to_string(),
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg".to_string(),
        ],
        "the object-store volumes go before the catalog Cluster"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "the finalizer is removed only after every delete"
    );

    let requests = requests.lock().expect("requests poisoned");
    assert!(
        requests.iter().any(|request| request.method == "GET"
            && request.path.ends_with("persistentvolumeclaims")
            && request
                .query
                .contains("labelSelector=app.kubernetes.io%2Finstance%3Dseaweedfs")),
        "only the SeaweedFS volumes are listed: {requests:?}"
    );
    let last_delete = requests
        .iter()
        .rposition(|request| request.method == "DELETE")
        .expect("the data deletes were issued");
    let finalizer_patch = requests
        .iter()
        .rposition(|request| request.method == "PATCH" && request.body.contains("\"finalizers\""))
        .expect("the finalizer was patched");
    assert!(
        finalizer_patch > last_delete,
        "the finalizer is removed after the deletes: {requests:?}"
    );
}

#[tokio::test]
async fn byo_s3_delete_skips_the_volumes_but_deletes_the_catalog() {
    let (client, requests) = deletion_mock_client(&[], &[], &[]);
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(json!({
            "dryRun": false,
            "deletionPolicy": "Delete",
            "storage": { "implementation": "byoS3", "bucket": "s3://acme-lake" }
        }))),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert_eq!(
        deleted(&requests),
        vec!["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg".to_string()],
        "BYO S3 deletes no volume; the catalog is still ours"
    );
    let requests = requests.lock().expect("requests poisoned");
    assert!(
        !requests
            .iter()
            .any(|request| request.path.contains("persistentvolumeclaims")),
        "the object store is not ours, so its PVCs are not even listed: {requests:?}"
    );
}

#[tokio::test]
async fn a_volume_delete_failure_keeps_the_finalizer() {
    let (client, requests) = deletion_mock_client(
        &[
            "data-seaweedfs-volume-0",
            "data-filer-seaweedfs-filer-0",
            "data-stardelt-seaweedfs-master-0",
        ],
        &[],
        &["data-seaweedfs-volume-0"],
    );
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(
            json!({ "dryRun": false, "deletionPolicy": "Delete" }),
        )),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(
        action,
        Action::requeue(Duration::from_secs(30)),
        "a failed delete is retried"
    );
    assert_eq!(
        deleted(&requests),
        vec![
            "/api/v1/namespaces/stardelt/persistentvolumeclaims/data-seaweedfs-volume-0"
                .to_string()
        ],
        "the volumes stop at the first failure"
    );
    assert!(
        patched_finalizers(&requests).is_empty(),
        "the finalizer stays until every data object is gone"
    );
}

#[tokio::test]
async fn a_delete_retry_tolerates_404s_and_finishes() {
    // A previous attempt removed two volumes and the Cluster but failed on
    // the last one; the next reconcile sees a stale list and 404s, which
    // are success.
    let (client, requests) = deletion_mock_client(
        &["data-stardelt-seaweedfs-master-0"],
        &["data-stardelt-seaweedfs-master-0", "lakekeeper-pg"],
        &[],
    );
    let helm = owned_helm();
    let ctx = Arc::new(Context::new(client, helm.clone()));

    let action = reconcile_lakehouse(
        Arc::new(deleting_lakehouse(
            json!({ "dryRun": false, "deletionPolicy": "Delete" }),
        )),
        ctx,
    )
    .await
    .expect("delete Lakehouse");

    assert_eq!(action, Action::await_change());
    assert_eq!(
        deleted(&requests),
        vec![
            "/api/v1/namespaces/stardelt/persistentvolumeclaims/data-stardelt-seaweedfs-master-0"
                .to_string(),
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg".to_string(),
        ],
        "the retry asks for the remaining objects and tolerates missing ones"
    );
    assert_eq!(
        patched_finalizers(&requests),
        vec![Vec::<String>::new()],
        "a retry that finds everything already gone removes the finalizer"
    );
}

#[tokio::test]
async fn platform_status_carries_ready_and_observed_generation() {
    let (client, requests) = status_mock_client(json!([]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 7 },
        "spec": {},
        "status": {
            "phase": "Planned",
            "observedGeneration": 6,
            "conditions": [{
                "type": "Ready",
                "status": "False",
                "reason": "Planned",
                "lastTransitionTime": "old"
            }]
        }
    }))
    .expect("deserialize PlatformInstance");

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile PlatformInstance");

    let status = patched_status(&requests, "platforminstances");
    assert_eq!(status["phase"], json!("Planned"));
    assert_eq!(status["observedGeneration"], json!(7));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Planned"));
    assert_eq!(ready["observedGeneration"], json!(7));
    assert_eq!(
        ready["lastTransitionTime"],
        json!("old"),
        "an unchanged Ready keeps its transition time"
    );
}

#[tokio::test]
async fn the_airflow_values_name_the_bus_only_with_the_streaming_pillar() {
    let (client, _requests) = mock_client("[]", "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();

    let mut on = overrides_context(&values);
    on.streaming = true;
    let on_values = resolve_component_values(&ctx, &on, "airflow")
        .await
        .expect("values");

    let off = overrides_context(&values);
    let off_values = resolve_component_values(&ctx, &off, "airflow")
        .await
        .expect("values");

    assert_eq!(
        on_values["kafka"]["bootstrap"],
        serde_json::json!("kafka-kafka-bootstrap:9092")
    );
    assert_eq!(off_values["kafka"]["bootstrap"], serde_json::json!(""));
    let extra_env = on_values["extraEnv"].as_str().expect("extraEnv");
    assert!(extra_env.contains("{{- if .Values.kafka.bootstrap }}"));
    assert!(extra_env.contains("PEGELONLINE_KAFKA_BOOTSTRAP"));
    assert_eq!(
        on_values["extraEnv"], off_values["extraEnv"],
        "the template is the same; kafka.bootstrap drives whether Helm renders the var"
    );
    let lakekeeper = resolve_component_values(&ctx, &on, "lakekeeper")
        .await
        .expect("values");
    let lakekeeper_off = resolve_component_values(&ctx, &off, "lakekeeper")
        .await
        .expect("values");
    assert_eq!(lakekeeper, lakekeeper_off);
}

#[tokio::test]
async fn the_trino_release_is_stamped_with_the_warehouse_resource_version() {
    let (client, _requests) = mock_client("[]", "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    overrides.trino_warehouses = Some("4711");

    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    assert_eq!(
        trino["coordinator"]["annotations"]["stardelt.io/trino-warehouses"],
        "4711"
    );

    // Without the identity overlay there is no mounted ConfigMap and no restart.
    overrides.identity = false;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    assert!(trino["coordinator"]["annotations"].is_null());
}
#[tokio::test]
async fn a_paused_lakehouse_writes_paused_and_applies_nothing() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse: Lakehouse = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt", "generation": 3 },
        "spec": { "clusterOperation": { "reconciliationPaused": true } },
        "status": { "phase": "Ready", "observedGeneration": 2, "components": [] }
    }))
    .expect("deserialize Lakehouse");

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile a paused Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    assert_eq!(status["phase"], json!("Paused"));
    assert_eq!(status["observedGeneration"], json!(3));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Paused"));
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a paused Lakehouse must not run helm"
    );
    let writes: Vec<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|r| r.method != "GET")
        .map(|r| format!("{} {}", r.method, r.path))
        .collect();
    assert_eq!(
        writes,
        vec!["PATCH /apis/stardelt.io/v1alpha1/namespaces/stardelt/lakehouses/main/status"],
        "a paused Lakehouse must write nothing but its own status"
    );
}

#[tokio::test]
async fn a_paused_platform_instance_writes_paused_and_applies_nothing() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 4 },
        "spec": { "clusterOperation": { "reconciliationPaused": true } },
        "status": { "phase": "Ready", "observedGeneration": 3, "components": [] }
    }))
    .expect("deserialize PlatformInstance");

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile a paused PlatformInstance");

    let status = patched_status(&requests, "platforminstances");
    assert_eq!(status["phase"], json!("Paused"));
    assert_eq!(status["observedGeneration"], json!(4));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Paused"));
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a paused PlatformInstance must not run helm"
    );
}

/// A `Lakehouse` that is stopped, carrying `annotations` and the given spec.
fn stopped_lakehouse(annotations: Option<serde_json::Value>, spec: serde_json::Value) -> Lakehouse {
    let mut metadata = json!({
        "name": "main",
        "namespace": "stardelt",
        "generation": 4,
        "finalizers": [LAKEHOUSE_FINALIZER]
    });
    if let Some(annotations) = annotations {
        metadata["annotations"] = annotations;
    }
    serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": metadata,
        "spec": spec,
        "status": {
            "phase": "Ready",
            "observedGeneration": 3,
            "conditions": [{
                "type": "Ready",
                "status": "True",
                "reason": "Ready",
                "lastTransitionTime": "old"
            }],
            "components": [{ "name": "lakekeeper", "ready": true }]
        }
    }))
    .expect("deserialize Lakehouse")
}

#[tokio::test]
async fn a_stopped_lakehouse_with_nothing_applied_writes_stopped() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse = stopped_lakehouse(
        None,
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile a stopped Lakehouse");

    let status = patched_status(&requests, "lakehouses");
    assert_eq!(status["phase"], json!("Stopped"));
    assert_eq!(status["observedGeneration"], json!(4));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Stopped"));
    assert_eq!(
        status["components"][0]["name"],
        json!("lakekeeper"),
        "a stopped Lakehouse keeps the last component list"
    );
    let calls = helm.calls.lock().expect("calls poisoned");
    assert!(
        !calls
            .iter()
            .any(|call| call.args.first().map(String::as_str) == Some("upgrade")),
        "a stopped Lakehouse must not apply a release"
    );
    assert!(
        patches_to(&requests, "/deployments").is_empty(),
        "nothing was applied, so there is nothing to scale: {:?}",
        patch_bodies(&requests)
    );
}

#[tokio::test]
async fn a_stopped_lakehouse_scales_every_recorded_workload() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse = stopped_lakehouse(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/lakekeeper":1,"StatefulSet/seaweedfs-master":1}"#
        })),
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile a stopped Lakehouse");

    let deployments = patches_to(&requests, "/deployments/lakekeeper");
    assert_eq!(deployments.len(), 1, "one patch per recorded Deployment");
    assert_eq!(deployments[0]["spec"]["replicas"], json!(0));
    let statefulsets = patches_to(&requests, "/statefulsets/seaweedfs-master");
    assert_eq!(statefulsets.len(), 1, "one patch per recorded StatefulSet");
    assert_eq!(statefulsets[0]["spec"]["replicas"], json!(0));
    let scaled: Vec<serde_json::Value> = patch_bodies(&requests)
        .into_iter()
        .filter(|body| body["spec"]["replicas"] == json!(0))
        .collect();
    assert_eq!(scaled.len(), 2, "exactly the two recorded workloads");
    for cluster in ["lakekeeper-pg", "openfga-pg"] {
        let patches = patches_to(&requests, &format!("/clusters/{cluster}"));
        assert_eq!(patches.len(), 1, "{cluster} is hibernated");
        assert_eq!(
            patches[0]["metadata"]["annotations"]["cnpg.io/hibernation"],
            json!("true")
        );
    }
    assert_eq!(
        patched_status(&requests, "lakehouses")["phase"],
        json!("Stopped")
    );
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a stopped Lakehouse that already recorded its workloads reads no manifests"
    );
}

/// What every `helm get manifest` answers in the first-stop test: one Deployment and one
/// StatefulSet, the two workloads the plan's releases render.
const FIRST_STOP_MANIFEST: &str = r#"---
# Source: lakekeeper/templates/deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: lakekeeper
  namespace: stardelt
---
# Source: seaweedfs/templates/statefulset.yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: seaweedfs-master
  namespace: stardelt
"#;

#[tokio::test]
async fn a_first_stop_discovers_the_workloads_and_records_them() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    helm.reply("get", FIRST_STOP_MANIFEST);
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse = stopped_lakehouse(
        None,
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile a first stop");

    // The record: written before anything was scaled, one entry per discovered workload
    // with the live replica count (the mock answers 1).
    let records = patches_to(&requests, "lakehouses/main");
    let recorded = records
        .iter()
        .find_map(|body| {
            body["metadata"]["annotations"]
                .get("stardelt.io/previous-replicas")
                .and_then(|value| value.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| panic!("no previous-replicas annotation: {records:?}"));
    let recorded: serde_json::Value =
        serde_json::from_str(&recorded).expect("the annotation is JSON");
    assert_eq!(
        recorded,
        json!({ "Deployment/lakekeeper": 1, "StatefulSet/seaweedfs-master": 1 })
    );

    // The scale-down: the set of names patched to zero, independent of component order
    // and of the count (the stub answers the same manifest to every release's `get`).
    let scaled: std::collections::BTreeSet<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|request| {
            request.method == "PATCH"
                && (request.path.contains("/deployments/")
                    || request.path.contains("/statefulsets/"))
        })
        .filter(|request| {
            let body: serde_json::Value =
                serde_json::from_str(&request.body).expect("patch body is JSON");
            body["spec"]["replicas"] == json!(0)
        })
        .map(|request| {
            request
                .path
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(
        scaled,
        std::collections::BTreeSet::from([
            "lakekeeper".to_string(),
            "seaweedfs-master".to_string()
        ])
    );

    for cluster in ["lakekeeper-pg", "openfga-pg"] {
        let patches = patches_to(&requests, &format!("/clusters/{cluster}"));
        assert!(
            patches.iter().any(|body| {
                body["metadata"]["annotations"]["cnpg.io/hibernation"] == json!("true")
            }),
            "{cluster} is hibernated: {patches:?}"
        );
    }

    assert_eq!(
        patched_status(&requests, "lakehouses")["phase"],
        json!("Stopped")
    );
    assert!(
        !helm
            .calls
            .lock()
            .expect("calls poisoned")
            .iter()
            .any(|call| call.args.first().map(String::as_str) == Some("upgrade")),
        "a first stop must not apply a release"
    );
}

#[tokio::test]
async fn an_unstoppped_lakehouse_restores_the_counts_and_removes_the_annotation() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let lakehouse = stopped_lakehouse(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/lakekeeper":1,"StatefulSet/seaweedfs-master":1}"#
        })),
        json!({ "clusterOperation": { "stopped": false } }),
    );

    reconcile_lakehouse(Arc::new(lakehouse), ctx)
        .await
        .expect("reconcile an unstoppped Lakehouse");

    let deployments = patches_to(&requests, "/deployments/lakekeeper");
    assert_eq!(deployments.len(), 1, "the Deployment is restored once");
    assert_eq!(deployments[0]["spec"]["replicas"], json!(1));
    let statefulsets = patches_to(&requests, "/statefulsets/seaweedfs-master");
    assert_eq!(statefulsets.len(), 1, "the StatefulSet is restored once");
    assert_eq!(statefulsets[0]["spec"]["replicas"], json!(1));
    for cluster in ["lakekeeper-pg", "openfga-pg"] {
        let patches = patches_to(&requests, &format!("/clusters/{cluster}"));
        let waking: Vec<&serde_json::Value> = patches
            .iter()
            .filter(|body| {
                body["metadata"]["annotations"]
                    .get("cnpg.io/hibernation")
                    .is_some()
            })
            .collect();
        assert_eq!(waking.len(), 1, "{cluster} is woken up exactly once");
        assert_eq!(
            waking[0]["metadata"]["annotations"]["cnpg.io/hibernation"],
            serde_json::Value::Null
        );
    }
    let recorded_patches = patches_to(&requests, "lakehouses/main");
    assert!(
        recorded_patches.iter().any(|body| {
            body["metadata"]["annotations"]["stardelt.io/previous-replicas"]
                == serde_json::Value::Null
        }),
        "the record is removed: {recorded_patches:?}"
    );
}

/// A cluster-scoped `PlatformInstance` with `annotations` and the given spec.
fn stopped_platform_instance(
    annotations: Option<serde_json::Value>,
    spec: serde_json::Value,
) -> PlatformInstance {
    let mut metadata = json!({ "name": "cluster", "generation": 4 });
    if let Some(annotations) = annotations {
        metadata["annotations"] = annotations;
    }
    serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": metadata,
        "spec": spec,
        "status": {
            "phase": "Ready",
            "observedGeneration": 3,
            "conditions": [{
                "type": "Ready",
                "status": "True",
                "reason": "Ready",
                "lastTransitionTime": "old"
            }],
            "components": [{ "name": "trino", "ready": true }]
        }
    }))
    .expect("deserialize PlatformInstance")
}

/// The recorded CNPG operator Deployment is dropped before anything is scaled: it is what
/// processes `cnpg.io/hibernation`, so a stop never touches it (operator#64).
#[test]
fn the_cnpg_operators_deployment_is_never_restored() {
    let workloads = recorded_workloads(
        r#"{"Deployment/cnpg-cloudnative-pg":1,"Deployment/keycloak":1}"#,
        "PlatformInstance 'cluster'",
    )
    .expect("a valid record");
    assert_eq!(
        workloads,
        vec![("Deployment".to_string(), "keycloak".to_string(), 1)]
    );
}

#[tokio::test]
async fn a_stopped_platforminstance_writes_stopped_and_calls_no_upgrade() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = stopped_platform_instance(
        None,
        json!({
            "dryRun": false,
            "pillars": { "pipelines": true, "dashboards": true },
            "clusterOperation": { "stopped": true }
        }),
    );

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile a stopped PlatformInstance");

    let status = patched_status(&requests, "platforminstances");
    assert_eq!(status["phase"], json!("Stopped"));
    assert_eq!(status["observedGeneration"], json!(4));
    let ready = &status["conditions"][0];
    assert_eq!(ready["type"], json!("Ready"));
    assert_eq!(ready["status"], json!("False"));
    assert_eq!(ready["reason"], json!("Stopped"));
    assert_eq!(
        status["components"][0]["name"],
        json!("trino"),
        "a stopped PlatformInstance keeps the last component list"
    );
    let calls = helm.calls.lock().expect("calls poisoned").clone();
    assert!(
        !calls
            .iter()
            .any(|call| call.args.first().map(String::as_str) == Some("upgrade")),
        "a stopped PlatformInstance must not apply a release"
    );
    assert!(
        !calls.iter().any(
            |call| call.args.get(1).map(String::as_str) == Some("manifest")
                && call.args.get(2).map(String::as_str) == Some("cnpg")
        ),
        "the CNPG operator's release is never read: {calls:?}"
    );
    assert!(
        patches_to(&requests, "/deployments").is_empty(),
        "nothing was applied, so there is nothing to scale: {:?}",
        patch_bodies(&requests)
    );
    assert!(
        patches_to(&requests, "/cronjobs/").is_empty(),
        "nothing was applied, so there is no CronJob to suspend: {:?}",
        patch_bodies(&requests)
    );
}

#[tokio::test]
async fn a_stopped_platforminstance_scales_the_platform_releases() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = stopped_platform_instance(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/keycloak":1,"Deployment/airflow-scheduler":1}"#
        })),
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile a stopped PlatformInstance");

    let keycloak = patches_to(&requests, "/deployments/keycloak");
    assert_eq!(keycloak.len(), 1, "one patch per recorded Deployment");
    assert_eq!(keycloak[0]["spec"]["replicas"], json!(0));
    let airflow = patches_to(&requests, "/deployments/airflow-scheduler");
    assert_eq!(airflow.len(), 1, "one patch per recorded Deployment");
    assert_eq!(airflow[0]["spec"]["replicas"], json!(0));
    let scaled: Vec<serde_json::Value> = patch_bodies(&requests)
        .into_iter()
        .filter(|body| body["spec"]["replicas"] == json!(0))
        .collect();
    assert_eq!(scaled.len(), 2, "exactly the two recorded workloads");
    for cluster in ["keycloak-pg", "nova-pg", "superset-pg", "airflow-pg"] {
        let patches = patches_to(&requests, &format!("/clusters/{cluster}"));
        assert_eq!(patches.len(), 1, "{cluster} is hibernated");
        assert_eq!(
            patches[0]["metadata"]["annotations"]["cnpg.io/hibernation"],
            json!("true")
        );
    }
    assert!(
        patches_to(&requests, "/deployments/cnpg-cloudnative-pg").is_empty(),
        "the CNPG operator's Deployment is never scaled"
    );
    let suspended: std::collections::BTreeSet<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|request| request.method == "PATCH" && request.path.contains("/cronjobs/"))
        .map(|request| {
            request
                .path
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(
        suspended,
        std::collections::BTreeSet::from([
            "superset-pg-dump".to_string(),
            "airflow-pg-dump".to_string(),
            "superset-group-roles".to_string(),
            "airflow-group-roles".to_string(),
        ]),
        "exactly the four database-reading CronJobs are suspended"
    );
    for cronjob in [
        "superset-pg-dump",
        "airflow-pg-dump",
        "superset-group-roles",
        "airflow-group-roles",
    ] {
        let patches = patches_to(&requests, &format!("/cronjobs/{cronjob}"));
        assert_eq!(patches.len(), 1, "{cronjob} is suspended once");
        assert_eq!(patches[0]["spec"]["suspend"], json!(true), "{cronjob}");
    }
    assert_eq!(
        patched_status(&requests, "platforminstances")["phase"],
        json!("Stopped")
    );
    assert!(
        helm.calls.lock().expect("calls poisoned").is_empty(),
        "a stopped PlatformInstance that already recorded its workloads reads no manifests"
    );
}

#[tokio::test]
async fn a_missing_cronjob_is_skipped_when_suspending_the_platform_databases() {
    let (client, requests) = status_mock_client_with_cronjob_errors(
        json!([]),
        std::collections::BTreeMap::from([
            ("superset-pg-dump".to_string(), 404),
            ("airflow-group-roles".to_string(), 404),
        ]),
    );
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let instance = stopped_platform_instance(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/keycloak":1}"#
        })),
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("a 404 CronJob is skipped, not an error");

    assert_eq!(
        patched_status(&requests, "platforminstances")["phase"],
        json!("Stopped")
    );
    for cronjob in ["airflow-pg-dump", "superset-group-roles"] {
        let patches = patches_to(&requests, &format!("/cronjobs/{cronjob}"));
        assert_eq!(patches.len(), 1, "{cronjob} is suspended once");
        assert_eq!(patches[0]["spec"]["suspend"], json!(true), "{cronjob}");
    }
}

#[tokio::test]
async fn a_cronjob_error_aborts_the_stop_before_writing_stopped_status() {
    let (client, requests) = status_mock_client_with_cronjob_errors(
        json!([]),
        std::collections::BTreeMap::from([("superset-group-roles".to_string(), 500)]),
    );
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let instance = stopped_platform_instance(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/keycloak":1}"#
        })),
        json!({ "dryRun": false, "clusterOperation": { "stopped": true } }),
    );

    let error = reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect_err("a 500 CronJob error stops the reconcile");
    match error {
        kube::Error::Api(e) => assert_eq!(e.code, 500),
        other => panic!("expected an Api error with code 500, got {other:?}"),
    }
    let stopped = patches_to(&requests, "platforminstances")
        .into_iter()
        .filter(|body| body["status"]["phase"] == json!("Stopped"))
        .count();
    assert_eq!(
        stopped, 0,
        "the suspension failure aborts before writing Stopped"
    );
}

#[tokio::test]
async fn a_dry_run_reconcile_reports_the_database_clusters_after_the_object_stores() {
    let (client, requests) = status_mock_client(json!([]));
    let ctx = Arc::new(Context::new(client, helm_stub()));
    let instance: PlatformInstance = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster", "generation": 1 },
        "spec": {
            "dryRun": true,
            "pillars": { "dashboards": true, "pipelines": true }
        }
    }))
    .expect("deserialize PlatformInstance");

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile a dry-run PlatformInstance");

    let status = patched_status(&requests, "platforminstances");
    let components = status["components"].as_array().expect("components");
    let names: Vec<&str> = components
        .iter()
        .filter_map(|component| component["name"].as_str())
        .collect();
    let position = |name: &str| {
        names
            .iter()
            .position(|candidate| *candidate == name)
            .unwrap_or_else(|| panic!("no {name} component: {names:?}"))
    };
    let store = position("barman-cloud-backups");
    let superset = position("superset-pg");
    let airflow = position("airflow-pg");
    assert!(
        store < superset && superset < airflow,
        "barman-cloud-backups before superset-pg before airflow-pg: {names:?}"
    );
    for cluster in ["superset-pg", "airflow-pg"] {
        let row = components
            .iter()
            .find(|component| component["name"] == json!(cluster))
            .expect("database component row");
        assert_eq!(row["ready"], json!(false), "{cluster}");
        let message = row["message"].as_str().unwrap_or_default();
        assert!(
            message.contains(&format!("planned (dry-run): Cluster {cluster}")),
            "{cluster}: {message}"
        );
    }
}

#[tokio::test]
async fn an_unstoppped_platforminstance_restores_the_counts() {
    let (client, requests) = status_mock_client(json!([]));
    let helm = helm_stub();
    let ctx = Arc::new(Context::new(client, helm.clone()));
    let instance = stopped_platform_instance(
        Some(json!({
            "stardelt.io/previous-replicas": r#"{"Deployment/keycloak":1,"Deployment/airflow-scheduler":1}"#
        })),
        json!({ "clusterOperation": { "stopped": false } }),
    );

    reconcile_platform(Arc::new(instance), ctx)
        .await
        .expect("reconcile an unstoppped PlatformInstance");

    let keycloak = patches_to(&requests, "/deployments/keycloak");
    assert_eq!(keycloak.len(), 1, "the Deployment is restored once");
    assert_eq!(keycloak[0]["spec"]["replicas"], json!(1));
    let airflow = patches_to(&requests, "/deployments/airflow-scheduler");
    assert_eq!(airflow.len(), 1, "the Deployment is restored once");
    assert_eq!(airflow[0]["spec"]["replicas"], json!(1));
    for cluster in ["keycloak-pg", "nova-pg", "superset-pg", "airflow-pg"] {
        let patches = patches_to(&requests, &format!("/clusters/{cluster}"));
        let waking: Vec<&serde_json::Value> = patches
            .iter()
            .filter(|body| {
                body["metadata"]["annotations"]
                    .get("cnpg.io/hibernation")
                    .is_some()
            })
            .collect();
        assert_eq!(waking.len(), 1, "{cluster} is woken up exactly once");
        assert_eq!(
            waking[0]["metadata"]["annotations"]["cnpg.io/hibernation"],
            serde_json::Value::Null
        );
    }
    let resumed: std::collections::BTreeSet<String> = requests
        .lock()
        .expect("requests poisoned")
        .iter()
        .filter(|request| request.method == "PATCH" && request.path.contains("/cronjobs/"))
        .map(|request| {
            request
                .path
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    assert_eq!(
        resumed,
        std::collections::BTreeSet::from([
            "superset-pg-dump".to_string(),
            "airflow-pg-dump".to_string(),
            "superset-group-roles".to_string(),
            "airflow-group-roles".to_string(),
        ]),
        "exactly the four database-reading CronJobs are unsuspended"
    );
    for cronjob in [
        "superset-pg-dump",
        "airflow-pg-dump",
        "superset-group-roles",
        "airflow-group-roles",
    ] {
        let patches = patches_to(&requests, &format!("/cronjobs/{cronjob}"));
        assert_eq!(patches.len(), 1, "{cronjob} is unsuspended once");
        assert_eq!(patches[0]["spec"]["suspend"], json!(false), "{cronjob}");
    }
    let recorded_patches = patches_to(&requests, "platforminstances/cluster");
    assert!(
        recorded_patches.iter().any(|body| {
            body["metadata"]["annotations"]["stardelt.io/previous-replicas"]
                == serde_json::Value::Null
        }),
        "the record is removed: {recorded_patches:?}"
    );
}

#[test]
fn a_job_without_the_label_maps_to_no_catalog() {
    let job: Job = serde_json::from_value(json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": { "name": "maint-gold-123", "namespace": "stardelt" }
    }))
    .expect("deserialize Job");
    assert_eq!(catalog_of_job(&job), None);
}

#[test]
fn a_job_maps_to_its_catalog_and_namespace() {
    let job: Job = serde_json::from_value(json!({
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": "maint-gold-123",
            "namespace": "stardelt",
            "labels": { "stardelt.io/catalog": "gold" }
        }
    }))
    .expect("deserialize Job");
    let mapped = catalog_of_job(&job).expect("a label maps the job to its catalog");
    assert_eq!(mapped.name, "gold");
    assert_eq!(mapped.namespace.as_deref(), Some("stardelt"));
}

#[test]
fn a_secret_maps_to_its_principal() {
    let secret: Secret = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": {
            "name": "sp-pipeline-demo",
            "namespace": "stardelt",
            "labels": { "stardelt.io/principal": "pipeline-demo" }
        }
    }))
    .expect("deserialize Secret");
    let mapped = principal_of_secret(&secret).expect("a label maps the secret to its principal");
    assert_eq!(mapped.name, "pipeline-demo");
    assert_eq!(mapped.namespace.as_deref(), Some("stardelt"));

    let unlabelled: Secret = serde_json::from_value(json!({
        "apiVersion": "v1",
        "kind": "Secret",
        "metadata": { "name": "unrelated", "namespace": "stardelt" }
    }))
    .expect("deserialize Secret");
    assert_eq!(principal_of_secret(&unlabelled), None);
}

#[tokio::test]
async fn a_readable_connection_becomes_a_read_only_source_catalog() {
    let conn = readable_connection("crm-db", "analytics");
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalog = trino["catalogs"]["src_crm_db"].as_str().expect("catalog");
    assert!(catalog.contains("connector.name=postgresql"));
    assert!(catalog.contains("connection-url=jdbc:postgresql://crm.example.com:5432/analytics"));
    assert!(catalog.contains("connection-user=${ENV:CONN_CRM_DB_USER}"));
    assert!(catalog.contains("connection-password=${ENV:CONN_CRM_DB_PASSWORD}"));
    let env = trino["env"].as_array().expect("env");
    let user_entry = env
        .iter()
        .find(|e| e["name"] == "CONN_CRM_DB_USER")
        .expect("user env");
    let pass_entry = env
        .iter()
        .find(|e| e["name"] == "CONN_CRM_DB_PASSWORD")
        .expect("pass env");
    for (entry, key) in [(user_entry, "user"), (pass_entry, "password")] {
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["name"], "conn-crm-db");
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["key"], key);
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["optional"], true);
    }
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let catalogs_rules = rules["catalogs"].as_array().expect("catalogs rules");
    let idx_ro = catalogs_rules
            .iter()
            .position(|r| r == &serde_json::json!({"catalog": "src_crm_db", "group": "\\Qanalytics\\E", "allow": "read-only"}))
            .expect("read-only rule");
    let idx_none = catalogs_rules
        .iter()
        .position(|r| r == &serde_json::json!({"catalog": "src_crm_db", "allow": "none"}))
        .expect("none rule");
    let idx_all = catalogs_rules
        .iter()
        .rposition(|r| r == &serde_json::json!({"allow": "all"}))
        .expect("catch-all");
    assert_eq!(idx_ro, 0, "the group's read-only rule comes first");
    assert_eq!(idx_none, 1, "then everyone else, administrators included");
    assert_eq!(
        catalogs_rules[2],
        serde_json::json!({"group": "stardelt-admins", "allow": "all"})
    );
    assert_eq!(idx_all, catalogs_rules.len() - 1);
}

#[tokio::test]
async fn a_readable_delta_connection_becomes_a_read_only_delta_lake_catalog() {
    let conn = delta_connection(
        "delta-lake",
        "analytics",
        Some("thrift://hive.example.com:9083"),
        Some("https://s3.example.com"),
        &["accessKey", "secretKey"],
    );
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalog = trino["catalogs"]["src_delta_lake"]
        .as_str()
        .expect("catalog");
    for expected in [
        "connector.name=delta_lake",
        "hive.metastore.uri=thrift://hive.example.com:9083",
        "fs.s3.enabled=true",
        "s3.endpoint=https://s3.example.com",
        "s3.region=us-east-1",
        "s3.path-style-access=true",
        "s3.aws-access-key=${ENV:CONN_DELTA_LAKE_ACCESSKEY}",
        "s3.aws-secret-key=${ENV:CONN_DELTA_LAKE_SECRETKEY}",
        "delta.security=read_only",
    ] {
        assert!(catalog.contains(expected), "missing {expected}: {catalog}");
    }
    for forbidden in [
        "seaweedfs-s3",
        "fs.native-s3.enabled",
        "delta.register-table-procedure.enabled=true",
        "${ENV:S3_ACCESS_KEY}",
        "${ENV:S3_SECRET_KEY}",
    ] {
        assert!(
            !catalog.contains(forbidden),
            "catalog must not contain {forbidden}: {catalog}"
        );
    }
    let env = trino["env"].as_array().expect("env");
    let entry = |name: &str, key: &str| {
        env.iter().any(|e| {
            e["name"] == name
                && e["valueFrom"]["secretKeyRef"]["name"] == "conn-delta-lake"
                && e["valueFrom"]["secretKeyRef"]["key"] == key
                && e["valueFrom"]["secretKeyRef"]["optional"] == true
        })
    };
    assert!(
        entry("CONN_DELTA_LAKE_ACCESSKEY", "accessKey"),
        "accessKey env"
    );
    assert!(
        entry("CONN_DELTA_LAKE_SECRETKEY", "secretKey"),
        "secretKey env"
    );
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let catalogs_rules = rules["catalogs"].as_array().expect("catalogs rules");
    assert_eq!(
        catalogs_rules[0],
        serde_json::json!({"catalog": "src_delta_lake", "group": "\\Qanalytics\\E", "allow": "read-only"})
    );
    assert_eq!(
        catalogs_rules[1],
        serde_json::json!({"catalog": "src_delta_lake", "allow": "none"})
    );
    assert_eq!(
        catalogs_rules[2],
        serde_json::json!({"group": "stardelt-admins", "allow": "all"})
    );
    assert_eq!(
        catalogs_rules.last().unwrap(),
        &serde_json::json!({"allow": "all"})
    );
}

#[tokio::test]
async fn a_readable_delta_connection_without_required_settings_renders_no_catalog() {
    for (hive, endpoint, keys) in [
        (
            None,
            Some("https://s3.example.com"),
            vec!["accessKey", "secretKey"],
        ),
        (
            Some("thrift://hive.example.com:9083"),
            None,
            vec!["accessKey", "secretKey"],
        ),
        (
            Some("thrift://hive.example.com:9083"),
            Some("https://s3.example.com"),
            vec!["accessKey"],
        ),
        (
            Some("thrift://hive.example.com:9083"),
            Some("https://s3.example.com"),
            vec!["secretKey"],
        ),
    ] {
        let conn = delta_connection("delta-lake", "analytics", hive, endpoint, &keys);
        let connections = serde_json::to_string(&vec![conn]).unwrap();
        let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
        let ctx = Context::new(client, helm_stub());
        let values = ComponentValues::default();
        let mut overrides = overrides_context(&values);
        overrides.identity = true;
        let trino = resolve_component_values(&ctx, &overrides, "trino")
            .await
            .expect("values");
        assert!(
            trino["catalogs"].get("src_delta_lake").is_none(),
            "catalog must be skipped for {hive:?} {endpoint:?} {keys:?}"
        );
        let rules_text = trino["accessControl"]["rules"]["rules.json"]
            .as_str()
            .expect("rules");
        assert!(
            !rules_text.contains("src_delta_lake"),
            "no file-access rule may name the skipped catalog: {rules_text}"
        );
    }
}

#[tokio::test]
async fn an_iceberg_rest_connection_becomes_a_read_only_external_catalog() {
    let conn = iceberg_rest_connection(
        "ext-catalog",
        "analytics",
        serde_json::json!({
            "uri": "https://catalog.example.com/api/catalog",
            "warehouse": "splic",
            "oauth2ServerUri": "https://catalog.example.com/api/catalog/v1/oauth/tokens",
            "oauth2Scope": "PRINCIPAL_ROLE:ALL"
        }),
        &["clientId", "clientSecret"],
    );
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalog = trino["catalogs"]["src_ext_catalog"]
        .as_str()
        .expect("catalog");
    for expected in [
        "connector.name=iceberg",
        "iceberg.catalog.type=rest",
        "iceberg.rest-catalog.uri=https://catalog.example.com/api/catalog",
        "iceberg.rest-catalog.warehouse=splic",
        "iceberg.rest-catalog.security=OAUTH2",
        "iceberg.rest-catalog.oauth2.server-uri=https://catalog.example.com/api/catalog/v1/oauth/tokens",
        "iceberg.rest-catalog.oauth2.credential=${ENV:CONN_EXT_CATALOG_CLIENTID}:${ENV:CONN_EXT_CATALOG_CLIENTSECRET}",
        "iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:ALL",
        "iceberg.rest-catalog.vended-credentials-enabled=true",
        "iceberg.security=read_only",
    ] {
        assert!(catalog.contains(expected), "missing {expected}: {catalog}");
    }
    assert!(!catalog.contains("s3.aws-access-key"));
    assert!(!catalog.contains("s3.aws-secret-key"));
    let env = trino["env"].as_array().expect("env");
    for (name, key) in [
        ("CONN_EXT_CATALOG_CLIENTID", "clientId"),
        ("CONN_EXT_CATALOG_CLIENTSECRET", "clientSecret"),
    ] {
        let entry = env
            .iter()
            .find(|e| e["name"] == name)
            .unwrap_or_else(|| panic!("{name} env entry"));
        assert_eq!(
            entry["valueFrom"]["secretKeyRef"]["name"],
            "conn-ext-catalog"
        );
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["key"], key);
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["optional"], true);
    }
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let catalogs_rules = rules["catalogs"].as_array().expect("catalogs rules");
    assert_eq!(
        catalogs_rules[0],
        serde_json::json!({"catalog": "src_ext_catalog", "group": "\\Qanalytics\\E", "allow": "read-only"})
    );
    assert_eq!(
        catalogs_rules[1],
        serde_json::json!({"catalog": "src_ext_catalog", "allow": "none"})
    );
    assert_eq!(
        catalogs_rules[2],
        serde_json::json!({"group": "stardelt-admins", "allow": "all"})
    );
    assert_eq!(
        catalogs_rules.last().unwrap(),
        &serde_json::json!({"allow": "all"})
    );
}

#[tokio::test]
async fn an_iceberg_rest_token_connection_uses_a_bearer_token() {
    let conn = iceberg_rest_connection(
        "ext-catalog",
        "analytics",
        serde_json::json!({
            "uri": "https://catalog.example.com/api/catalog",
            "warehouse": "splic"
        }),
        &["token"],
    );
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalog = trino["catalogs"]["src_ext_catalog"]
        .as_str()
        .expect("catalog");
    assert!(catalog.contains("iceberg.rest-catalog.oauth2.token=${ENV:CONN_EXT_CATALOG_TOKEN}"));
    assert!(!catalog.contains("iceberg.rest-catalog.oauth2.credential"));
    assert!(!catalog.contains("iceberg.rest-catalog.oauth2.server-uri"));
    assert!(!catalog.contains("iceberg.rest-catalog.oauth2.scope"));
    let env = trino["env"].as_array().expect("env");
    let entry = env
        .iter()
        .find(|e| e["name"] == "CONN_EXT_CATALOG_TOKEN")
        .expect("token env");
    assert_eq!(
        entry["valueFrom"]["secretKeyRef"]["name"],
        "conn-ext-catalog"
    );
    assert_eq!(entry["valueFrom"]["secretKeyRef"]["key"], "token");
    assert_eq!(entry["valueFrom"]["secretKeyRef"]["optional"], true);
}

#[tokio::test]
async fn a_connection_that_is_not_readable_leaves_trino_alone() {
    let mut conn = readable_connection("crm-db", "analytics");
    conn["spec"]["readableAsCatalog"] = serde_json::json!(false);
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalogs = trino["catalogs"].as_object().expect("catalogs");
    assert!(!catalogs.contains_key("src_crm_db"));
    assert!(catalogs.contains_key("warehouse"));
    let env = trino["env"].as_array().expect("env");
    assert!(!env.iter().any(|e| e["name"] == "CONN_CRM_DB_USER"));
    // rules string equals the identity file's (no readable connection)
    let (client2, _) = mock_client_with("[]", "[]", "[]", "[]");
    let ctx2 = Context::new(client2, helm_stub());
    let trino2 = resolve_component_values(&ctx2, &overrides, "trino")
        .await
        .expect("values");
    assert_eq!(
        trino["accessControl"]["rules"]["rules.json"],
        trino2["accessControl"]["rules"]["rules.json"]
    );
}

#[tokio::test]
async fn a_readable_connection_with_unsafe_settings_renders_no_catalog() {
    let mut conn = readable_connection("crm-db", "analytics");
    conn["spec"]["config"]["database"] = serde_json::json!("analytics?x=1");
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalogs = trino["catalogs"].as_object().expect("catalogs");
    assert!(!catalogs.contains_key("src_crm_db"));
    let env = trino["env"].as_array().expect("env");
    assert!(!env.iter().any(|e| e["name"] == "CONN_CRM_DB_USER"));
    // rules string equals the one rendered with no connection
    let (client2, _) = mock_client_with("[]", "[]", "[]", "[]");
    let ctx2 = Context::new(client2, helm_stub());
    let trino2 = resolve_component_values(&ctx2, &overrides, "trino")
        .await
        .expect("values");
    assert_eq!(
        trino["accessControl"]["rules"]["rules.json"],
        trino2["accessControl"]["rules"]["rules.json"]
    );
}

#[tokio::test]
async fn a_lakehouse_without_identity_renders_no_source_catalogs() {
    let conn = readable_connection("crm-db", "analytics");
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, "[]");
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = false;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalogs = trino["catalogs"].as_object().expect("catalogs");
    assert!(!catalogs.keys().any(|k| k.starts_with("src_")));
    let env = trino["env"].as_array().expect("env");
    assert!(!env.iter().any(|e| {
        e["name"]
            .as_str()
            .map(|n| n.starts_with("CONN_"))
            .unwrap_or(false)
    }));
}

#[test]
fn source_catalogs_refuse_a_rules_document_they_cannot_edit() {
    let catalogs = vec![SourceCatalog {
        name: "crm-db".to_string(),
        group: "analytics".to_string(),
        kind: SourceCatalogKind::Postgresql {
            host: "h".to_string(),
            port: "5432".to_string(),
            database: "d".to_string(),
        },
    }];

    // not JSON
    let mut values = serde_json::json!({
        "catalogs": {},
        "env": [],
        "accessControl": { "rules": { "rules.json": "not json" } }
    });
    let err = add_source_catalogs(&mut values, &catalogs).unwrap_err();
    assert!(err.contains("are not JSON"), "err: {err}");

    // no catch-all
    let rules = serde_json::json!({"catalogs": []});
    let mut values2 = serde_json::json!({
        "catalogs": {},
        "env": [],
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    let err2 = add_source_catalogs(&mut values2, &catalogs).unwrap_err();
    assert!(err2.contains("catch-all"), "err: {err2}");

    // valid document returns Ok and catch-all stays last
    let rules = serde_json::json!({"catalogs": [{"allow": "all"}]});
    let mut values3 = serde_json::json!({
        "catalogs": {},
        "env": [],
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    add_source_catalogs(&mut values3, &catalogs).expect("ok");
    let rules_text = values3["accessControl"]["rules"]["rules.json"]
        .as_str()
        .unwrap();
    let rules: serde_json::Value = serde_json::from_str(rules_text).unwrap();
    let arr = rules["catalogs"].as_array().unwrap();
    assert_eq!(arr.last().unwrap(), &serde_json::json!({"allow": "all"}));
    assert_eq!(
        arr[0],
        serde_json::json!({"catalog": "src_crm_db", "group": "\\Qanalytics\\E", "allow": "read-only"})
    );
    assert_eq!(
        arr[1],
        serde_json::json!({"catalog": "src_crm_db", "allow": "none"})
    );
}

#[test]
fn two_source_catalogs_keep_their_order_at_the_top() {
    let catalogs = vec![
        SourceCatalog {
            name: "crm-db".to_string(),
            group: "analytics".to_string(),
            kind: SourceCatalogKind::Postgresql {
                host: "h".to_string(),
                port: "5432".to_string(),
                database: "d".to_string(),
            },
        },
        SourceCatalog {
            name: "erp-db".to_string(),
            group: "finance".to_string(),
            kind: SourceCatalogKind::Postgresql {
                host: "h".to_string(),
                port: "5432".to_string(),
                database: "d".to_string(),
            },
        },
    ];
    let rules = serde_json::json!({"catalogs": [{"group": "stardelt-admins", "allow": "all"}, {"allow": "all"}]});
    let mut values = serde_json::json!({
        "catalogs": {},
        "env": [],
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    add_source_catalogs(&mut values, &catalogs).expect("ok");
    let rules_text = values["accessControl"]["rules"]["rules.json"]
        .as_str()
        .unwrap();
    let rules: serde_json::Value = serde_json::from_str(rules_text).unwrap();
    let arr = rules["catalogs"].as_array().unwrap();
    assert_eq!(
        arr,
        &vec![
            serde_json::json!({"catalog": "src_crm_db", "group": "\\Qanalytics\\E", "allow": "read-only"}),
            serde_json::json!({"catalog": "src_crm_db", "allow": "none"}),
            serde_json::json!({"catalog": "src_erp_db", "group": "\\Qfinance\\E", "allow": "read-only"}),
            serde_json::json!({"catalog": "src_erp_db", "allow": "none"}),
            serde_json::json!({"group": "stardelt-admins", "allow": "all"}),
            serde_json::json!({"allow": "all"}),
        ]
    );
}

#[tokio::test]
async fn a_ready_catalog_becomes_a_trino_catalog_with_file_rules() {
    let catalog = ready_catalog(
        "journey",
        json!([
            {"group": "writers", "verb": "write"},
            {"group": "writers", "verb": "create"},
            {"group": "readers", "verb": "select"}
        ]),
    );
    let catalogs = serde_json::to_string(&vec![catalog]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", "[]", &catalogs);
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let warehouse = trino["catalogs"]["warehouse"].as_str().expect("warehouse");
    let journey = trino["catalogs"]["journey"].as_str().expect("catalog");
    assert_eq!(
        journey,
        warehouse.replace(
            "iceberg.rest-catalog.warehouse=warehouse",
            "iceberg.rest-catalog.warehouse=journey"
        ),
        "every property except the warehouse name is copied byte-for-byte"
    );
    assert!(journey.contains("iceberg.rest-catalog.warehouse=journey"));
    assert!(journey.contains("iceberg.rest-catalog.vended-credentials-enabled=true"));
    assert!(journey.contains(
            "iceberg.rest-catalog.oauth2.credential=${ENV:CATALOG_CLIENT_ID}:${ENV:CATALOG_CLIENT_SECRET}"
        ));
    assert!(journey.contains("iceberg.rest-catalog.oauth2.server-uri=${ENV:CATALOG_TOKEN_URL}"));
    assert!(journey.contains("s3.endpoint=http://seaweedfs-s3:8333"));
    assert!(journey.contains("fs.cache.enabled=true"));

    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let rules = rules["catalogs"].as_array().expect("catalog rules");
    let admins = rules
        .iter()
        .position(|r| r == &json!({"group": "stardelt-admins", "allow": "all"}))
        .expect("admins rule");
    let system = rules
        .iter()
        .position(|r| r["catalog"] == "system")
        .expect("system rule");
    let readers = rules
        .iter()
        .position(|r| {
            r == &json!({"catalog": "journey", "group": "\\Qreaders\\E", "allow": "read-only"})
        })
        .expect("read-only rule");
    let writers = rules
        .iter()
        .position(|r| r == &json!({"catalog": "journey", "group": "\\Qwriters\\E", "allow": "all"}))
        .expect("allow rule");
    let none = rules
        .iter()
        .position(|r| r == &json!({"catalog": "journey", "allow": "none"}))
        .expect("none rule");
    assert_eq!(
        readers,
        admins + 1,
        "groups are sorted and follow the admins"
    );
    assert_eq!(writers, admins + 2);
    assert_eq!(none, admins + 3);
    assert!(
        none < system,
        "the none rule appears before the system rule"
    );
    assert_eq!(rules.last().unwrap(), &json!({"allow": "all"}));
}

#[tokio::test]
async fn a_catalog_that_is_not_ready_renders_no_trino_catalog() {
    let mut catalog = ready_catalog("journey", json!([{"group": "readers", "verb": "select"}]));
    catalog["status"]["phase"] = json!("Provisioning");
    let catalogs = serde_json::to_string(&vec![catalog]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", "[]", &catalogs);
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let catalogs = trino["catalogs"].as_object().expect("catalogs");
    assert!(!catalogs.contains_key("journey"));
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    assert!(
        !rules["catalogs"]
            .as_array()
            .expect("catalog rules")
            .iter()
            .any(|r| r["catalog"] == "journey")
    );
    let (client2, _) = mock_client_with("[]", "[]", "[]", "[]");
    let ctx2 = Context::new(client2, helm_stub());
    let trino2 = resolve_component_values(&ctx2, &overrides, "trino")
        .await
        .expect("values");
    assert_eq!(
        trino["accessControl"]["rules"]["rules.json"],
        trino2["accessControl"]["rules"]["rules.json"]
    );
}

#[tokio::test]
async fn an_external_catalog_renders_a_read_only_trino_catalog() {
    let conn = iceberg_rest_connection(
        "prod-iceberg",
        "analytics",
        json!({
            "uri": "https://catalog.example.com/api/catalog",
            "warehouse": "splic",
            "oauth2ServerUri": "https://catalog.example.com/api/catalog/v1/oauth/tokens",
            "oauth2Scope": "PRINCIPAL_ROLE:ALL"
        }),
        &["clientId", "clientSecret"],
    );
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let mut catalog = ready_catalog(
        "mobility",
        json!([
            {"group": "readers", "verb": "select"},
            {"group": "analysts", "verb": "browse"}
        ]),
    );
    catalog["spec"]["source"] = json!("external");
    catalog["spec"]["external"] =
        json!({"connectionRef": "prod-iceberg", "readOnly": true, "environment": "prod"});
    let catalogs = serde_json::to_string(&vec![catalog]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, &catalogs);
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");

    let catalog = trino["catalogs"]["mobility"]
        .as_str()
        .expect("external catalog");
    for expected in [
        "connector.name=iceberg",
        "iceberg.catalog.type=rest",
        "iceberg.rest-catalog.uri=https://catalog.example.com/api/catalog",
        "iceberg.rest-catalog.warehouse=splic",
        "iceberg.rest-catalog.security=OAUTH2",
        "iceberg.rest-catalog.oauth2.server-uri=https://catalog.example.com/api/catalog/v1/oauth/tokens",
        "iceberg.rest-catalog.oauth2.credential=${ENV:CONN_PROD_ICEBERG_CLIENTID}:${ENV:CONN_PROD_ICEBERG_CLIENTSECRET}",
        "iceberg.rest-catalog.oauth2.scope=PRINCIPAL_ROLE:ALL",
        "iceberg.rest-catalog.vended-credentials-enabled=true",
        "iceberg.security=read_only",
    ] {
        assert!(catalog.contains(expected), "missing {expected}: {catalog}");
    }
    assert!(
        !catalog.contains("s3."),
        "external catalog has no static S3 keys: {catalog}"
    );

    // The same connection is also readableAsCatalog, so the env entries must appear once.
    assert!(
        trino["catalogs"]["src_prod_iceberg"].is_string(),
        "the source catalog uses the same connection"
    );
    let env = trino["env"].as_array().expect("env");
    let names: Vec<&str> = env
        .iter()
        .filter_map(|entry| entry["name"].as_str())
        .collect();
    let unique: std::collections::BTreeSet<&str> = names.iter().copied().collect();
    assert_eq!(
        names.len(),
        unique.len(),
        "env names deduplicated: {names:?}"
    );
    for (name, key) in [
        ("CONN_PROD_ICEBERG_CLIENTID", "clientId"),
        ("CONN_PROD_ICEBERG_CLIENTSECRET", "clientSecret"),
    ] {
        assert_eq!(
            names.iter().filter(|entry| **entry == name).count(),
            1,
            "{name} appears once"
        );
        let entry = env
            .iter()
            .find(|entry| entry["name"] == name)
            .unwrap_or_else(|| panic!("{name} env entry"));
        assert_eq!(
            entry["valueFrom"]["secretKeyRef"]["name"],
            "conn-prod-iceberg"
        );
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["key"], key);
        assert_eq!(entry["valueFrom"]["secretKeyRef"]["optional"], true);
    }

    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let rules = rules["catalogs"].as_array().expect("catalog rules");
    let mobility: Vec<&serde_json::Value> = rules
        .iter()
        .filter(|rule| rule["catalog"] == "mobility")
        .collect();
    assert_eq!(
        mobility,
        vec![
            &json!({"catalog": "mobility", "group": "stardelt-admins", "allow": "read-only"}),
            &json!({"catalog": "mobility", "group": "\\Qanalysts\\E", "allow": "read-only"}),
            &json!({"catalog": "mobility", "group": "\\Qreaders\\E", "allow": "read-only"}),
            &json!({"catalog": "mobility", "allow": "none"}),
        ]
    );
    assert!(
        rules
            .iter()
            .filter(|rule| rule["catalog"] == "mobility")
            .all(|rule| rule["allow"] != "all"),
        "external catalog rules are strictly read-only"
    );
    let admins = rules
        .iter()
        .position(|rule| rule == &json!({"group": "stardelt-admins", "allow": "all"}))
        .expect("global admin allow-all");
    let last_external = rules
        .iter()
        .rposition(|rule| rule["catalog"] == "mobility")
        .expect("external rules");
    assert!(
        last_external < admins,
        "external catalog rules must come before the global admin allow-all"
    );
    assert_eq!(rules.last().unwrap(), &json!({"allow": "all"}));
}

#[tokio::test]
async fn an_external_catalog_with_a_missing_or_invalid_connection_is_skipped() {
    let wrong_type =
        serde_json::to_string(&vec![readable_connection("prod-iceberg", "analytics")]).unwrap();
    let bad_settings = serde_json::to_string(&vec![iceberg_rest_connection(
        "prod-iceberg",
        "analytics",
        json!({"uri": "not-a-url", "warehouse": "splic"}),
        &["token"],
    )])
    .unwrap();
    for (label, connections) in [
        ("missing", "[]"),
        ("wrong type", wrong_type.as_str()),
        ("bad settings", bad_settings.as_str()),
    ] {
        let mut catalog =
            ready_catalog("mobility", json!([{"group": "readers", "verb": "select"}]));
        catalog["spec"]["source"] = json!("external");
        catalog["spec"]["external"] = json!({"connectionRef": "prod-iceberg", "readOnly": true});
        let catalogs = serde_json::to_string(&vec![catalog]).unwrap();
        let (client, _requests) = mock_client_with("[]", "[]", connections, &catalogs);
        let ctx = Context::new(client, helm_stub());
        let values = ComponentValues::default();
        let mut overrides = overrides_context(&values);
        overrides.identity = true;
        let trino = resolve_component_values(&ctx, &overrides, "trino")
            .await
            .expect("values");
        assert!(
            !trino["catalogs"]
                .as_object()
                .expect("catalogs")
                .contains_key("mobility"),
            "{label}: external catalog must be skipped"
        );
        let rules_text = trino["accessControl"]["rules"]["rules.json"]
            .as_str()
            .expect("rules");
        let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
        assert!(
            !rules["catalogs"]
                .as_array()
                .expect("catalog rules")
                .iter()
                .any(|rule| rule["catalog"] == "mobility"),
            "{label}: skipped external catalog must render no rule"
        );
    }
}

#[tokio::test]
async fn warehouse_invalid_and_reserved_catalog_names_are_skipped() {
    let catalogs = serde_json::to_string(&vec![
        ready_catalog("warehouse", json!([{"group": "readers", "verb": "select"}])),
        ready_catalog("tpch", json!([{"group": "readers", "verb": "select"}])),
        ready_catalog("Bad_Name", json!([{"group": "readers", "verb": "select"}])),
    ])
    .unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", "[]", &catalogs);
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let rendered = trino["catalogs"].as_object().expect("catalogs");
    assert_eq!(
        rendered.len(),
        1,
        "only the static warehouse catalog remains"
    );
    assert!(rendered.contains_key("warehouse"));
    assert!(!rendered.contains_key("tpch"));
    assert!(!rendered.contains_key("Bad_Name"));
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let rules = rules["catalogs"].as_array().expect("catalog rules");
    for name in ["warehouse", "tpch", "Bad_Name"] {
        assert!(
            !rules.iter().any(|r| r["catalog"] == name),
            "skipped catalog {name} rendered a rule"
        );
    }
}

#[tokio::test]
async fn source_catalog_rules_still_lead_catalog_domain_rules() {
    let conn = readable_connection("crm-db", "analytics");
    let connections = serde_json::to_string(&vec![conn]).unwrap();
    let catalog = ready_catalog("journey", json!([{"group": "writers", "verb": "write"}]));
    let catalogs = serde_json::to_string(&vec![catalog]).unwrap();
    let (client, _requests) = mock_client_with("[]", "[]", &connections, &catalogs);
    let ctx = Context::new(client, helm_stub());
    let values = ComponentValues::default();
    let mut overrides = overrides_context(&values);
    overrides.identity = true;
    let trino = resolve_component_values(&ctx, &overrides, "trino")
        .await
        .expect("values");
    let rules_text = trino["accessControl"]["rules"]["rules.json"]
        .as_str()
        .expect("rules");
    let rules: serde_json::Value = serde_json::from_str(rules_text).expect("json");
    let rules = rules["catalogs"].as_array().expect("catalog rules");
    assert_eq!(
        rules[0],
        json!({"catalog": "src_crm_db", "group": "\\Qanalytics\\E", "allow": "read-only"})
    );
    assert_eq!(rules[1], json!({"catalog": "src_crm_db", "allow": "none"}));
    assert_eq!(
        rules[2],
        json!({"group": "stardelt-admins", "allow": "all"})
    );
    assert_eq!(
        rules[3],
        json!({"catalog": "journey", "group": "\\Qwriters\\E", "allow": "all"})
    );
    assert_eq!(rules[4], json!({"catalog": "journey", "allow": "none"}));
    let system = rules
        .iter()
        .position(|r| r["catalog"] == "system")
        .expect("system rule");
    assert!(4 < system);
    for rule in &rules[..system] {
        if rule.get("group").is_some() {
            continue;
        }
        assert_ne!(rule["allow"], "all");
        assert!(!rule["catalog"].as_str().unwrap_or("").contains("system"));
    }
    assert_eq!(rules.last().unwrap(), &json!({"allow": "all"}));
}

#[test]
fn catalog_domains_refuse_a_rules_document_they_cannot_edit() {
    let domains = vec![CatalogDomain {
        name: "journey".to_string(),
        grants: vec![CatalogGrant {
            group: "readers".to_string(),
            verb: DataVerb::Select,
        }],
        kind: CatalogDomainKind::Internal,
    }];
    let warehouse = "connector.name=iceberg\niceberg.rest-catalog.warehouse=warehouse\n";

    // not JSON
    let mut values = serde_json::json!({
        "catalogs": { "warehouse": warehouse },
        "accessControl": { "rules": { "rules.json": "not json" } }
    });
    let err = add_catalog_domains(&mut values, &domains).unwrap_err();
    assert!(err.contains("are not JSON"), "err: {err}");

    // no catch-all
    let rules = json!({"catalogs": [{"group": "stardelt-admins", "allow": "all"}]});
    let mut values2 = serde_json::json!({
        "catalogs": { "warehouse": warehouse },
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    let err2 = add_catalog_domains(&mut values2, &domains).unwrap_err();
    assert!(err2.contains("catch-all"), "err: {err2}");

    // no admins entry
    let rules = json!({"catalogs": [
        {"catalog": "system", "allow": "read-only"},
        {"allow": "all"}
    ]});
    let mut values3 = serde_json::json!({
        "catalogs": { "warehouse": warehouse },
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    let err3 = add_catalog_domains(&mut values3, &domains).unwrap_err();
    assert!(err3.contains("stardelt-admins"), "err: {err3}");

    // valid document renders the catalog and inserts its rule after admins
    let rules = json!({"catalogs": [
        {"group": "stardelt-admins", "allow": "all"},
        {"catalog": "system", "allow": "read-only"},
        {"allow": "all"}
    ]});
    let mut values4 = serde_json::json!({
        "catalogs": { "warehouse": warehouse },
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    add_catalog_domains(&mut values4, &domains).expect("ok");
    let rules: serde_json::Value = serde_json::from_str(
        values4["accessControl"]["rules"]["rules.json"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        rules["catalogs"],
        json!([
            {"group": "stardelt-admins", "allow": "all"},
            {"catalog": "journey", "group": "\\Qreaders\\E", "allow": "read-only"},
            {"catalog": "journey", "allow": "none"},
            {"catalog": "system", "allow": "read-only"},
            {"allow": "all"}
        ])
    );
}

#[test]
fn dotted_group_names_are_quoted_in_file_rules() {
    let warehouse = "connector.name=iceberg\niceberg.rest-catalog.warehouse=warehouse\n";
    let rules = json!({"catalogs": [
        {"group": "stardelt-admins", "allow": "all"},
        {"catalog": "system", "allow": "read-only"},
        {"allow": "all"}
    ]});
    let mut values = serde_json::json!({
        "catalogs": { "warehouse": warehouse },
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    add_catalog_domains(
        &mut values,
        &[CatalogDomain {
            name: "journey".to_string(),
            grants: vec![CatalogGrant {
                group: "team.data".to_string(),
                verb: DataVerb::Write,
            }],
            kind: CatalogDomainKind::Internal,
        }],
    )
    .expect("ok");
    let rules: serde_json::Value = serde_json::from_str(
        values["accessControl"]["rules"]["rules.json"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let rules = rules["catalogs"].as_array().unwrap();
    let rule = rules
            .iter()
            .position(|r| {
                r == &serde_json::json!({"catalog": "journey", "group": "\\Qteam.data\\E", "allow": "all"})
            })
            .expect("quoted catalog domain rule");
    assert_eq!(
        rules[rule],
        serde_json::json!({"catalog": "journey", "group": "\\Qteam.data\\E", "allow": "all"})
    );

    let rules = json!({
        "catalogs": [{"group": "stardelt-admins", "allow": "all"}, {"allow": "all"}]
    });
    let mut values = serde_json::json!({
        "catalogs": {},
        "env": [],
        "accessControl": { "rules": { "rules.json": serde_json::to_string(&rules).unwrap() } }
    });
    add_source_catalogs(
        &mut values,
        &[SourceCatalog {
            name: "crm-db".to_string(),
            group: "team.data".to_string(),
            kind: SourceCatalogKind::Postgresql {
                host: "h".to_string(),
                port: "5432".to_string(),
                database: "d".to_string(),
            },
        }],
    )
    .expect("ok");
    let rules: serde_json::Value = serde_json::from_str(
        values["accessControl"]["rules"]["rules.json"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    let rules = rules["catalogs"].as_array().unwrap();
    let rule = rules
            .iter()
            .position(|r| {
                r == &serde_json::json!({"catalog": "src_crm_db", "group": "\\Qteam.data\\E", "allow": "read-only"})
            })
            .expect("quoted source catalog rule");
    assert_eq!(
        rules[rule],
        serde_json::json!({"catalog": "src_crm_db", "group": "\\Qteam.data\\E", "allow": "read-only"})
    );
}

#[test]
fn a_catalog_wakes_its_lakehouse() {
    let catalog: Catalog = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Catalog",
        "metadata": { "name": "journey", "namespace": "stardelt" },
        "spec": {
            "lakehouseRef": { "name": "main" },
            "owner": "stardelt-users"
        }
    }))
    .expect("deserialize");
    assert_eq!(
        lakehouse_of_catalog(&catalog),
        Some(ObjectRef::new("main").within("stardelt"))
    );
    let catalog2: Catalog = serde_json::from_value(json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Catalog",
        "metadata": { "name": "journey" },
        "spec": {
            "lakehouseRef": { "name": "main" },
            "owner": "stardelt-users"
        }
    }))
    .expect("deserialize");
    assert_eq!(lakehouse_of_catalog(&catalog2), None);
}

#[test]
fn a_connection_wakes_its_namespaces_lakehouse() {
    let conn: Connection = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": "crm-db", "namespace": "stardelt" },
        "spec": {
            "scope": "group",
            "ownerGroup": "analytics",
            "type": "postgresql",
            "config": { "host": "crm.example.com", "database": "analytics" }
        }
    }))
    .expect("deserialize");
    assert_eq!(
        lakehouse_of_connection(&conn),
        Some(ObjectRef::new("main").within("stardelt"))
    );
    let conn2: Connection = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": "crm-db" },
        "spec": {
            "scope": "group",
            "ownerGroup": "analytics",
            "type": "postgresql",
            "config": { "host": "crm.example.com", "database": "analytics" }
        }
    }))
    .expect("deserialize");
    assert_eq!(lakehouse_of_connection(&conn2), None);
}
