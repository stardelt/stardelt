//! Controller runtime.
//!
//! Watches the stardelt CRDs and reconciles them into real resources:
//! - `PlatformInstance` → platform-level prerequisites (CNPG operator), once
//! - `Lakehouse` → its namespace-scoped plan (storage + catalog)
//! - `Connection` → an External Secrets sync (see [`crate::connection`])
//! - `Volume` → readiness and resolved prefix against its catalog and connection (see [`crate::volume`])
//! - `ServicePrincipal` → validation and its credentials Secret check (see [`crate::principal`])
//! - `StreamApp` → a SparkApplication job (see [`crate::stream_app`])
//! - `SparkCluster` → the Spark Operator's `SparkConnect` server (see [`crate::spark_cluster`])
//! - `Pipeline` → one read-only ConfigMap per `spark-pipeline` task (see [`crate::spark_project`])
//!
//! Applies go through Helm. Both resources default to `dryRun: true`, so a new
//! resource plans first and changes nothing until explicitly flipped.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use futures::StreamExt;
// Not under `k8s_openapi::api` (the rest of the group-version types are); the ticket's step 2
// put it in that block and it does not resolve there.
use k8s_openapi::api::{
    admissionregistration::v1::ValidatingAdmissionPolicyBinding,
    apps::v1::{Deployment, StatefulSet},
    batch::v1::{CronJob, Job},
    core::v1::{ConfigMap, PersistentVolumeClaim, Pod, Secret},
    rbac::v1::{ClusterRole, ClusterRoleBinding},
};
use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::CustomResourceDefinition;
use kube::{
    Api,
    Client,
    ResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams},
    core::DynamicObject,
    // `ObjectRef` is `kube::runtime::reflector::ObjectRef` in kube 5.1; the rest of the
    // ticket's step 1 is as written.
    runtime::{Controller, controller::Action, reflector::ObjectRef},
};
use serde_json::json;

use crate::connection::reconcile_connection;
use crate::crd::Profile;
use crate::crd::{
    AgentPod, Catalog, CatalogGrant, CatalogSource, ComponentStatus, ComponentValues, Condition,
    Connection, ConnectionScope, ConnectionType, DataVerb, DeletionPolicy, DeployStage,
    IdentityMode, Lakehouse, LakehouseStatus, Pipeline, PlatformInstance, PlatformInstanceSpec,
    PlatformInstanceStatus, SecretsMode, ServicePrincipal, SparkCluster, StorageImpl, StreamApp,
    ValuesSource, Volume,
};
use crate::helm::{
    CommandHelmRunner, HelmRelease, HelmRunner, is_deployed, is_owned, last_deployed_revision,
    manifest_args, rendered_workloads, stuck_pending,
};
use crate::objects::{cnpg_cluster_resource, platform_owner};
use crate::planner::{
    ComponentPlan, chart_repo, chart_version, plan_lakehouse, plan_pillars, plan_platform,
};
use crate::prerequisites::{AIRFLOW_CLUSTER, CATALOG_CLUSTER, NOVA_CLUSTER, SUPERSET_CLUSTER};
use crate::principal::reconcile_principal;
use crate::provision::{
    ensure_access_sync, ensure_airflow_group_roles, ensure_airflow_network_policy,
    ensure_airflow_pg, ensure_airflow_pg_network_policy, ensure_airflow_rbac,
    ensure_airflow_secrets, ensure_archive, ensure_barman_cloud, ensure_bootstrap,
    ensure_catalog_database, ensure_catalog_principals, ensure_control_plane_network_policies,
    ensure_default_deny_ingress, ensure_discovery, ensure_external_group_stores,
    ensure_external_store, ensure_group_stores, ensure_identity, ensure_identity_secrets,
    ensure_ingress, ensure_kafka_broker, ensure_keycloak, ensure_keycloak_pg,
    ensure_keycloak_pg_network_policy, ensure_lakekeeper_network_policy,
    ensure_lakekeeper_pg_network_policy, ensure_namespace, ensure_notebook_public_egress,
    ensure_notebooks_bucket, ensure_nova, ensure_nova_events, ensure_nova_pg,
    ensure_nova_pg_network_policy, ensure_nova_session, ensure_openbao_init,
    ensure_openbao_network_policy, ensure_openbao_seal_key, ensure_openfga_database,
    ensure_openfga_network_policy, ensure_openfga_pg_network_policy, ensure_pg_dumps,
    ensure_pipeline_notebook_egress, ensure_s3_secrets, ensure_seaweedfs_network_policy,
    ensure_seaweedfs_s3_network_policy, ensure_secrets_mode, ensure_spark,
    ensure_superset_group_roles, ensure_superset_network_policy, ensure_superset_pg,
    ensure_superset_pg_network_policy, ensure_superset_rbac, ensure_superset_secrets,
    ensure_trino_auth_secrets, ensure_trino_config_maps, ensure_trino_network_policy,
    ensure_trino_tls, ensure_volumes_bucket,
};
use crate::stop;
use crate::values::{deep_merge, effective_values, identity_values, parse_values_document};
use crate::volume::reconcile_volume;

pub struct Context {
    pub client: Client,
    pub helm: Arc<dyn HelmRunner>,
    /// Keycloak's Service, called directly (never through the API server proxy: kube's auth
    /// layer replaces an `Authorization` header with the operator's own token, #856).
    pub keycloak: Arc<dyn crate::principal_keycloak::KeycloakTransport>,
    /// The cached `PlatformInstance` list (#274 rule 5): every principal reconcile reads it
    /// instead of a cluster-wide LIST.
    pub platforms: kube::runtime::reflector::Store<PlatformInstance>,
    /// The namespace's `stardelt-identity` ConfigMap, cached (#274 rule 5). Two reconciles read
    /// it on every pass and it changes only when an administrator edits identity settings.
    pub identity: kube::runtime::reflector::Store<ConfigMap>,
}

impl Context {
    /// A context whose platform and identity stores are detached (tests that never ask for a
    /// `PlatformInstance` or the identity contract): the stores answer empty and no watcher runs.
    pub fn new(client: Client, helm: Arc<dyn HelmRunner>) -> Self {
        let (platforms, _writer) = kube::runtime::reflector::store();
        let (identity, _identity_writer) = kube::runtime::reflector::store();
        Self {
            client,
            helm,
            keycloak: Arc::new(crate::principal_keycloak::HttpKeycloakTransport),
            platforms,
            identity,
        }
    }
}

pub async fn run() -> anyhow::Result<()> {
    let client = Client::try_default().await?;
    apply_crds(&client).await?;
    // Leader election (#75): only the replica that holds the Lease reconciles. Outside a
    // pod (`cargo run`) there is no POD_NAME and every controller starts at once.
    let Some((pod, namespace)) = crate::leader::identity() else {
        return run_controllers(client).await;
    };
    loop {
        crate::leader::acquire(client.clone(), &namespace, &pod).await?;
        crate::metrics::set_leader(true);
        tracing::info!(pod = %pod, "leading; controllers started");
        let mut renewer = tokio::spawn(crate::leader::keep(
            client.clone(),
            namespace.clone(),
            pod.clone(),
        ));
        let reason = tokio::select! {
            reason = &mut renewer => match reason {
                Ok(reason) => reason,
                Err(error) => anyhow::bail!("the lease renewer stopped: {error}"),
            },
            result = run_controllers(client.clone()) => {
                renewer.abort();
                crate::metrics::set_leader(false);
                return result;
            }
        };
        crate::metrics::set_leader(false);
        // Dropping `run_controllers` cancels every watcher before another replica can take
        // the Lease; `helm.rs` sets `kill_on_drop(true)` so no `helm` child outlives it.
        tracing::warn!(reason = %reason, "lost the leader lease; standing down until it is free");
    }
}

async fn run_controllers(client: Client) -> anyhow::Result<()> {
    use kube::runtime::{WatchStreamExt, reflector, watcher};

    // `PlatformInstance` is cluster-scoped and changes only when an administrator edits one, so
    // one reflector store feeds every reconcile that looks it up (#274 rule 5). `wait_until_ready`
    // before the first controller starts matters: an empty store would send a cold start down the
    // external-identity branch in `principal::reconcile_principal`.
    let (platforms, writer) = reflector::store();
    let stream = reflector::reflector(
        writer,
        watcher(
            Api::<PlatformInstance>::all(client.clone()),
            watcher::Config::default(),
        ),
    );
    // Polled here rather than in a detached task: dropping `run_controllers` (a lost lease) must
    // end this watch with the controllers, not leave a second reflector running.
    let mut pump = std::pin::pin!(
        stream
            .applied_objects()
            .for_each(|_| futures::future::ready(()))
    );
    tokio::select! {
        _ = &mut pump => {
            anyhow::bail!("the PlatformInstance store stopped before its first list");
        }
        ready = platforms.wait_until_ready() => {
            ready.map_err(|_| {
                anyhow::anyhow!("the PlatformInstance store stopped before its first list")
            })?;
        }
    }
    // The identity ConfigMap is read by two reconciles and changes rarely (#274 rule 5). A field
    // selector keeps the watch to one object; the store's pump must stay polled in the final
    // `loop` below, or the store would freeze after the first list.
    let (identity, identity_writer) = reflector::store();
    let identity_stream = reflector::reflector(
        identity_writer,
        watcher(
            Api::<ConfigMap>::all(client.clone()),
            watcher::Config::default().fields("metadata.name=stardelt-identity"),
        ),
    );
    let mut identity_pump = std::pin::pin!(
        identity_stream
            .applied_objects()
            .for_each(|_| futures::future::ready(()))
    );
    tokio::select! {
        _ = &mut identity_pump => {
            anyhow::bail!("the stardelt-identity store stopped before its first list");
        }
        ready = identity.wait_until_ready() => {
            ready.map_err(|_| {
                anyhow::anyhow!("the stardelt-identity store stopped before its first list")
            })?;
        }
    }
    let ctx = Arc::new(Context {
        client: client.clone(),
        helm: Arc::new(CommandHelmRunner),
        keycloak: Arc::new(crate::principal_keycloak::HttpKeycloakTransport),
        platforms,
        identity,
    });

    let lakehouses = Controller::new(
        Api::<Lakehouse>::all(client.clone()),
        watcher::Config::default(),
    )
    .watches(
        Api::<Connection>::all(client.clone()),
        watcher::Config::default(),
        |connection: Connection| lakehouse_of_connection(&connection),
    )
    .watches(
        Api::<Catalog>::all(client.clone()),
        watcher::Config::default(),
        |catalog: Catalog| lakehouse_of_catalog(&catalog),
    )
    .run(
        |obj, ctx| crate::metrics::timed("lakehouse", reconcile_lakehouse(obj, ctx)),
        error_policy,
        ctx.clone(),
    );
    let platforms = Controller::new(
        Api::<PlatformInstance>::all(client.clone()),
        watcher::Config::default(),
    )
    // Nova mounts volume credentials, so a Volume change must re-render its Deployment.
    .watches(
        Api::<Volume>::all(client.clone()),
        watcher::Config::default(),
        |volume: Volume| platform_of_volume(&volume),
    )
    .run(
        |obj, ctx| crate::metrics::timed("platform", reconcile_platform(obj, ctx)),
        error_policy,
        ctx.clone(),
    );

    let connections = Controller::new(
        Api::<Connection>::all(client.clone()),
        watcher::Config::default(),
    )
    .run(
        |obj, ctx| crate::metrics::timed("connection", reconcile_connection(obj, ctx)),
        error_policy,
        ctx.clone(),
    );

    let volumes = Controller::new(
        Api::<Volume>::all(client.clone()),
        watcher::Config::default(),
    )
    .run(
        |obj, ctx| crate::metrics::timed("volume", reconcile_volume(obj, ctx)),
        error_policy,
        ctx.clone(),
    );

    let principals = Controller::new(
        Api::<ServicePrincipal>::all(client.clone()),
        watcher::Config::default(),
    )
    // The credentials Secret is written by the platform's Keycloak sync
    // (`platform/scripts/keycloak-sync-principal.sh`), not owned by the principal, so a label
    // maps it back (#274 rule 4).
    .watches(
        Api::<Secret>::all(client.clone()),
        watcher::Config::default().labels("stardelt.io/principal"),
        |secret: Secret| principal_of_secret(&secret),
    )
    .run(
        |obj, ctx| crate::metrics::timed("principal", reconcile_principal(obj, ctx)),
        error_policy,
        ctx.clone(),
    );

    let deploy_stages = Controller::new(
        Api::<DeployStage>::all(client.clone()),
        watcher::Config::default(),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed(
                "deploy_stage",
                crate::deploy_stage_keycloak::reconcile_deploy_stage(obj, ctx),
            )
        },
        error_policy,
        ctx.clone(),
    );

    let agent_pods = Controller::new(
        Api::<AgentPod>::all(client.clone()),
        watcher::Config::default(),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed("agent_pod", crate::agent_pod::reconcile_agent_pod(obj, ctx))
        },
        error_policy,
        ctx.clone(),
    );

    let spark_projects = Controller::new(
        Api::<Pipeline>::all(client.clone()),
        watcher::Config::default(),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed(
                "spark_project",
                crate::spark_project::reconcile_spark_project(obj, ctx),
            )
        },
        error_policy,
        ctx.clone(),
    );

    let streams = Controller::new(
        Api::<StreamApp>::all(client.clone()),
        watcher::Config::default(),
    )
    // The `SparkApplication` lives in the compute namespace while the `StreamApp` lives in
    // the platform namespace, so no owner reference can link them
    // (stardelt/stardelt#3084). The labels the reconcile writes map it back (#274 rule 4).
    .watches_with(
        Api::<DynamicObject>::all_with(
            client.clone(),
            &crate::objects::spark_application_resource(),
        ),
        crate::objects::spark_application_resource(),
        watcher::Config::default().labels(crate::spark::STREAM_APP_LABEL),
        |app: DynamicObject| crate::stream_app::stream_of_spark_application(&app),
    )
    // The driver pod is not owned by the StreamApp, so a label maps it back (#274 rule 4):
    // a pod that terminates wakes the reconcile instead of a 5 s poll.
    .watches(
        Api::<Pod>::all(client.clone()),
        watcher::Config::default().labels("sparkoperator.k8s.io/app-name"),
        |pod: Pod| crate::stream_app::stream_of_pod(&pod),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed(
                "stream_app",
                crate::stream_app::reconcile_stream_app(obj, ctx),
            )
        },
        crate::stream_app::error_policy,
        ctx.clone(),
    );

    let spark_clusters = Controller::new(
        Api::<SparkCluster>::all(client.clone()),
        watcher::Config::default(),
    )
    // The `SparkConnect` lives in the compute namespace while the `SparkCluster` lives in
    // the platform namespace, so no owner reference can link them (stardelt/stardelt#3083
    // slice 5). The labels the reconcile writes map it back (#274 rule 4).
    .watches_with(
        Api::<DynamicObject>::all_with(client.clone(), &crate::objects::spark_connect_resource()),
        crate::objects::spark_connect_resource(),
        watcher::Config::default().labels(crate::spark::SPARK_CLUSTER_LABEL),
        |connect: DynamicObject| crate::spark_cluster::cluster_of_connect(&connect),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed(
                "spark_cluster",
                crate::spark_cluster::reconcile_spark_cluster(obj, ctx),
            )
        },
        crate::spark_cluster::error_policy,
        ctx.clone(),
    );

    let catalogs = Controller::new(
        Api::<Catalog>::all(client.clone()),
        watcher::Config::default(),
    )
    // The maintenance Job is owned by the CronJob, not by the `Catalog`; the label the operator
    // puts on the job template maps it back (#274 rule 4).
    .watches(
        Api::<Job>::all(client.clone()),
        watcher::Config::default().labels("stardelt.io/catalog"),
        |job: Job| catalog_of_job(&job),
    )
    .run(
        |obj, ctx| {
            crate::metrics::timed("catalog", crate::maintenance::reconcile_catalog(obj, ctx))
        },
        crate::maintenance::error_policy,
        ctx.clone(),
    );

    tracing::info!(
        "stardelt-operator watching PlatformInstance, Lakehouse, Connection, Volume, ServicePrincipal, DeployStage, AgentPod, Pipeline, StreamApp, SparkCluster and Catalog"
    );
    futures::pin_mut!(
        lakehouses,
        platforms,
        connections,
        volumes,
        principals,
        deploy_stages,
        agent_pods,
        spark_projects,
        streams,
        spark_clusters,
        catalogs,
        identity_pump
    );
    loop {
        tokio::select! {
            _ = &mut pump => anyhow::bail!("the PlatformInstance store stopped"),
            _ = &mut identity_pump => anyhow::bail!("the stardelt-identity store stopped"),
            _ = lakehouses.next() => {}
            _ = platforms.next() => {}
            _ = connections.next() => {}
            _ = volumes.next() => {}
            _ = principals.next() => {}
            _ = deploy_stages.next() => {}
            _ = agent_pods.next() => {}
            _ = spark_projects.next() => {}
            _ = streams.next() => {}
            _ = spark_clusters.next() => {}
            _ = catalogs.next() => {}
        }
    }
}

/// The `Catalog` a maintenance Job belongs to. By label, not by owner reference: the Job is
/// owned by the CronJob (`maintenance::cron_job`), and `Controller::owns` follows owner
/// references only (kube-runtime 5.1).
fn catalog_of_job(job: &Job) -> Option<ObjectRef<Catalog>> {
    let catalog = job.labels().get("stardelt.io/catalog")?;
    Some(ObjectRef::new(catalog).within(job.namespace().as_deref()?))
}

/// The `ServicePrincipal` a credentials Secret belongs to: `stardelt.io/principal`, written by
/// `platform/scripts/keycloak-sync-principal.sh` (and by `platform/Makefile` `sync-principal`).
fn principal_of_secret(secret: &Secret) -> Option<ObjectRef<ServicePrincipal>> {
    let principal = secret.labels().get("stardelt.io/principal")?;
    Some(ObjectRef::new(principal).within(secret.namespace().as_deref()?))
}

/// The PlatformInstance a Volume wakes: volumes live in the platform namespace and the
/// install's PlatformInstance is named `cluster`.
fn platform_of_volume(volume: &Volume) -> Option<ObjectRef<PlatformInstance>> {
    volume.namespace().map(|_| ObjectRef::new("cluster"))
}

/// The Lakehouse a Connection belongs to (#1895 slice B): the install's Lakehouse is named
/// `main` and lives in the platform namespace, which is also where its Connections live.
fn lakehouse_of_connection(connection: &Connection) -> Option<ObjectRef<Lakehouse>> {
    connection
        .namespace()
        .map(|namespace| ObjectRef::new("main").within(&namespace))
}

/// The Lakehouse a Catalog belongs to: `lakehouseRef` names it in the Catalog's namespace.
fn lakehouse_of_catalog(catalog: &Catalog) -> Option<ObjectRef<Lakehouse>> {
    catalog
        .namespace()
        .map(|namespace| ObjectRef::new(&catalog.spec.lakehouse_ref.name).within(&namespace))
}

/// Apply every CRD this operator serves, server-side, before the controllers watch them
/// (operator#606). `chart/crds/` stays for a fresh `helm install`, where the kinds must exist
/// before this pod can run; both paths are idempotent server-side applies.
///
/// A failure is returned, not swallowed: in a pod the caller exits non-zero and the container
/// restarts, so a schema the API server refuses is visible instead of silently skipped.
pub async fn apply_crds(client: &Client) -> anyhow::Result<()> {
    let api: Api<CustomResourceDefinition> = Api::all(client.clone());
    let params = PatchParams::apply("stardelt-operator").force();
    for crd in crate::crd::crd_documents() {
        let name = crd
            .metadata
            .name
            .clone()
            .expect("a generated CRD carries its name");
        api.patch(&name, &params, &Patch::Apply(&crd))
            .await
            .with_context(|| format!("applying CRD {name}"))?;
        tracing::info!(crd = %name, "CRD applied");
    }
    Ok(())
}

/// The Ready condition for a phase. Keeps the previous transition time while the status is unchanged.
fn ready_condition(
    phase: &str,
    generation: Option<i64>,
    previous: Option<&Condition>,
    now: &str,
    message: Option<String>,
) -> Condition {
    let status = if phase == "Ready" { "True" } else { "False" };
    crate::conditions::set_condition(
        previous.map(std::slice::from_ref).unwrap_or(&[]),
        "Ready",
        status,
        phase,
        message,
        generation,
        now,
    )
}

pub(crate) fn now_rfc3339() -> String {
    k8s_openapi::jiff::Timestamp::now().to_string()
}

/// Per-component value overrides for one resource, plus the namespace that
/// `valuesFrom` references default to (`None` for cluster-scoped resources,
/// which have no namespace of their own).
struct OverridesContext<'a> {
    scope_namespace: Option<&'a str>,
    overrides: &'a ComponentValues,
    profile: Profile,
    /// The platform has an IdP and Trino's key material is complete: the identity overlay
    /// (values/trino-identity.yaml) belongs in Trino's effective values. `false` without an
    /// identity contract.
    identity: bool,
    /// `spec.baseDomain`, for the identity overlays that name a public host (Superset's Trino
    /// datasources). `None` on the Lakehouse path: a Lakehouse has no base domain and its plan
    /// contains no Superset.
    base_domain: Option<&'a str>,
    /// The issuer URL from the identity contract (ConfigMap `stardelt-identity` key `issuerUrl`):
    /// the catalog's `LAKEKEEPER__OPENID_PROVIDER_URI`. `None` without an identity contract.
    issuer: Option<&'a str>,
    /// `metadata.resourceVersion` of ConfigMap `trino-warehouses`, stamped into the coordinator's
    /// pod template. The resource-group file manager reads the file once at startup and the
    /// operator installs no Reloader (D-op-3), so this is what turns a `SqlWarehouse` class
    /// change into a coordinator roll. `None` when the ConfigMap does not exist yet.
    trino_warehouses: Option<&'a str>,
    /// `spec.pillars.streaming`: the bus exists, so Airflow may be told where it is.
    streaming: bool,
}

/// Outcome of applying (or planning) one component plan.
struct PlanOutcome {
    components: Vec<ComponentStatus>,
    /// False when any component's values could not be resolved. That component
    /// is reported in `components` with the reason; the rest of the plan still
    /// proceeds, so one broken reference never blocks the whole Lakehouse.
    values_resolved: bool,
}

/// Overrides keyed by a component the plan does not contain are almost always a
/// typo (`polaris` while the catalog is Lakekeeper, say); log them loudly.
fn warn_unknown_overrides(plan: &[ComponentPlan], overrides: &ComponentValues) {
    let planned: std::collections::BTreeSet<&str> = plan.iter().map(|c| c.name).collect();
    let named = overrides
        .values
        .keys()
        .map(|k| (k.as_str(), "values"))
        .chain(overrides.set.keys().map(|k| (k.as_str(), "set")))
        .chain(
            overrides
                .values_from
                .keys()
                .map(|k| (k.as_str(), "valuesFrom")),
        );
    for (component, field) in named {
        if !planned.contains(component) {
            tracing::warn!(
                component,
                field,
                "value override names no planned component; ignored"
            );
        }
    }
}

/// Resolve the raw values document referenced by `spec.valuesFrom.<component>`.
///
/// Nothing is cached: the document is read on every reconcile, so a ConfigMap or
/// Secret that changed in GitOps is picked up on the next requeue — and a
/// document that cannot be read is never silently replaced by stale or default
/// values.
async fn resolve_values_from(
    client: &Client,
    scope_namespace: Option<&str>,
    source: &ValuesSource,
) -> Result<serde_json::Value, String> {
    let (kind, reference, is_secret) = match (&source.config_map_ref, &source.secret_ref) {
        (Some(reference), None) => ("ConfigMap", reference, false),
        (None, Some(reference)) => ("Secret", reference, true),
        (Some(_), Some(_)) => {
            return Err("configMapRef and secretRef are mutually exclusive".into());
        }
        (None, None) => return Err("one of configMapRef or secretRef is required".into()),
    };
    let Some(namespace) = reference.namespace.as_deref().or(scope_namespace) else {
        return Err(format!(
            "a cluster-scoped resource has no default namespace; set namespace ({kind} {})",
            reference.name
        ));
    };

    let document = read_referenced_key(
        client,
        kind,
        namespace,
        &reference.name,
        &reference.key,
        is_secret,
    )
    .await?;

    parse_values_document(&document).map_err(|e| {
        format!(
            "{kind} {namespace}/{} key {:?}: {e}",
            reference.name, reference.key
        )
    })
}

/// Read one key of a ConfigMap or Secret in `namespace`. Secret values arrive
/// base64-decoded and must be UTF-8. Errors are complete status messages.
async fn read_referenced_key(
    client: &Client,
    kind: &str,
    namespace: &str,
    name: &str,
    key: &str,
    is_secret: bool,
) -> Result<String, String> {
    if is_secret {
        let secret: Secret = Api::namespaced(client.clone(), namespace)
            .get(name)
            .await
            .map_err(|e| not_found_or(e, format!("{kind} {namespace}/{name}")))?;
        let bytes = secret
            .data
            .unwrap_or_default()
            .remove(key)
            .ok_or_else(|| format!("{kind} {namespace}/{name} has no key {key:?}"))?;
        String::from_utf8(bytes.0).map_err(|_| {
            format!("{kind} {namespace}/{name} key {key:?} is not UTF-8; the document must be text")
        })
    } else {
        let config_map: ConfigMap = Api::namespaced(client.clone(), namespace)
            .get(name)
            .await
            .map_err(|e| not_found_or(e, format!("{kind} {namespace}/{name}")))?;
        config_map
            .data
            .unwrap_or_default()
            .remove(key)
            .ok_or_else(|| format!("{kind} {namespace}/{name} has no key {key:?}"))
    }
}

/// Keep the common case in status short: a 404 is "not found", not a wall of
/// `ApiError` JSON.
fn not_found_or(error: kube::Error, reference: String) -> String {
    match error {
        kube::Error::Api(response) if response.code == 404 => format!("{reference} not found"),
        other => format!("{reference}: {other}"),
    }
}

/// What a readable `Connection` reaches (#1895 slice B, #71 slice 1b).
#[derive(Debug, Clone, PartialEq, Eq)]
enum SourceCatalogKind {
    Postgresql {
        host: String,
        port: String,
        database: String,
    },
    IcebergRest {
        uri: String,
        warehouse: String,
        oauth_server_uri: Option<String>,
        oauth_scope: Option<String>,
        credentials: IcebergRestCredentials,
    },
    Delta {
        hive_metastore_uri: String,
        s3_endpoint: String,
        s3_region: String,
    },
}

/// How an `iceberg-rest` connection holds its credential (#71).
#[derive(Debug, Clone, PartialEq, Eq)]
enum IcebergRestCredentials {
    Token,
    Client,
}

/// One `Connection` the operator renders as a read-only Trino catalog (#1895 slice B).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceCatalog {
    /// The connection's name: `crm-db` becomes the catalog `src_crm_db`.
    name: String,
    /// The group that may read it: the connection's `ownerGroup`.
    group: String,
    kind: SourceCatalogKind,
}

/// How a Ready `Catalog` is rendered into Trino: a local Lakekeeper domain or a read-only
/// external Iceberg REST catalog backed by a `Connection` (#71).
#[derive(Debug, Clone, PartialEq, Eq)]
enum CatalogDomainKind {
    Internal,
    External {
        connection_name: String,
        uri: String,
        warehouse: String,
        oauth_server_uri: Option<String>,
        oauth_scope: Option<String>,
        credentials: IcebergRestCredentials,
    },
}

/// One Ready `Catalog` the operator renders into Trino: its name and its grants.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CatalogDomain {
    name: String,
    grants: Vec<CatalogGrant>,
    kind: CatalogDomainKind,
}

/// Every `Catalog` in `namespace` whose status phase is `Ready`, sorted by name so the
/// release fingerprint is stable. `warehouse` is the static platform catalog and is skipped;
/// a hand-written Catalog that fails the CRD's rules is logged and skipped, as with
/// `source_catalogs`. An external Catalog is resolved against its `Connection` in the same
/// namespace and skipped with a warning when that connection is missing or invalid.
async fn catalog_domains(
    client: &kube::Client,
    namespace: &str,
) -> Result<Vec<CatalogDomain>, String> {
    let catalogs = kube::Api::<Catalog>::namespaced(client.clone(), namespace)
        .list(&kube::api::ListParams::default())
        .await
        .map_err(|e| format!("catalogs in {namespace}: {e}"))?;
    let connections = kube::Api::<Connection>::namespaced(client.clone(), namespace)
        .list(&kube::api::ListParams::default())
        .await
        .map_err(|e| format!("connections in {namespace}: {e}"))?;
    let connections: std::collections::BTreeMap<String, Connection> = connections
        .items
        .into_iter()
        .filter_map(|connection| {
            connection
                .metadata
                .name
                .clone()
                .map(|name| (name, connection))
        })
        .collect();
    let mut domains = Vec::new();
    for catalog in catalogs.items {
        let name = catalog.metadata.name.clone().unwrap_or_default();
        if catalog.status.as_ref().map(|status| status.phase.as_str()) != Some("Ready") {
            continue;
        }
        if name == "warehouse" {
            continue;
        }
        if let Err(message) = catalog.spec.validate(&name) {
            tracing::warn!(catalog = %name, %message, "Catalog is not valid; skipped");
            continue;
        }
        let kind = match catalog.spec.source {
            CatalogSource::Internal => CatalogDomainKind::Internal,
            CatalogSource::External => {
                let Some(external) = catalog.spec.external.as_ref() else {
                    tracing::warn!(catalog = %name, "external Catalog without spec.external; skipped");
                    continue;
                };
                let connection_name = external.connection_ref.clone();
                let Some(connection) = connections.get(&connection_name) else {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        "external Catalog references a missing Connection; skipped"
                    );
                    continue;
                };
                if connection.spec.scope != ConnectionScope::Group {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        "external Catalog Connection is not scope group; skipped"
                    );
                    continue;
                }
                if connection.spec.type_ != ConnectionType::IcebergRest {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        "external Catalog Connection is not type iceberg-rest; skipped"
                    );
                    continue;
                }
                if let Err(message) = connection.spec.validate(&connection_name) {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        %message,
                        "external Catalog Connection is not valid; skipped"
                    );
                    continue;
                }
                let has_key = |key: &str| {
                    connection
                        .spec
                        .secret
                        .as_ref()
                        .is_some_and(|secret| secret.keys.iter().any(|k| k == key))
                };
                let has_token = has_key("token");
                if let Err(message) = stardelt_crds::connection::iceberg_rest_catalog_settings_ok(
                    &connection.spec.config,
                    has_token,
                ) {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        %message,
                        "external Catalog Connection settings are not valid; skipped"
                    );
                    continue;
                }
                let credentials = if has_token {
                    IcebergRestCredentials::Token
                } else if has_key("clientId") && has_key("clientSecret") {
                    IcebergRestCredentials::Client
                } else {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        "external Catalog Connection has no token or clientId/clientSecret secret keys; skipped"
                    );
                    continue;
                };
                let setting = |key: &str| {
                    connection
                        .spec
                        .config
                        .get(key)
                        .map(|value| value.trim().to_string())
                        .filter(|value| !value.is_empty())
                };
                let (Some(uri), Some(warehouse)) = (setting("uri"), setting("warehouse")) else {
                    tracing::warn!(
                        catalog = %name,
                        connection = %connection_name,
                        "external Catalog Connection without uri or warehouse; skipped"
                    );
                    continue;
                };
                CatalogDomainKind::External {
                    connection_name,
                    uri,
                    warehouse,
                    oauth_server_uri: setting("oauth2ServerUri"),
                    oauth_scope: setting("oauth2Scope"),
                    credentials,
                }
            }
        };
        domains.push(CatalogDomain {
            name,
            grants: catalog.spec.grants,
            kind,
        });
    }
    domains.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(domains)
}

/// Every `Connection` in `namespace` marked `readableAsCatalog`, sorted by name so the
/// release fingerprint is stable. Slice 1 of #1895: the CRD rule on the field already holds
/// scope `group`, type `postgresql` and `config.database`; a hand-written resource that
/// skipped the rule is logged and skipped rather than rendered into an unusable URL.
async fn source_catalogs(
    client: &kube::Client,
    namespace: &str,
) -> Result<Vec<SourceCatalog>, String> {
    let connections = kube::Api::<Connection>::namespaced(client.clone(), namespace)
        .list(&kube::api::ListParams::default())
        .await
        .map_err(|e| format!("connections in {namespace}: {e}"))?;
    let mut catalogs = Vec::new();
    for connection in connections.items {
        if !connection.spec.readable_as_catalog {
            continue;
        }
        let name = connection.metadata.name.clone().unwrap_or_default();
        // The same rules Nova and the Connection controller apply (#1895): a resource written by
        // hand with settings that are not plain names is skipped, never rendered.
        if let Err(message) = connection.spec.validate(&name) {
            tracing::warn!(connection = %name, %message, "readableAsCatalog connection is not valid; skipped");
            continue;
        }
        let Some(group) = connection.spec.owner_group.clone() else {
            tracing::warn!(connection = %name, "readableAsCatalog without ownerGroup; skipped");
            continue;
        };
        let setting = |key: &str| {
            connection
                .spec
                .config
                .get(key)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        let kind = match connection.spec.type_ {
            ConnectionType::Postgresql => {
                let (Some(host), Some(database)) = (setting("host"), setting("database")) else {
                    tracing::warn!(connection = %name, "readableAsCatalog without host or database; skipped");
                    continue;
                };
                SourceCatalogKind::Postgresql {
                    host,
                    port: setting("port").unwrap_or_else(|| "5432".to_string()),
                    database,
                }
            }
            ConnectionType::IcebergRest => {
                let (Some(uri), Some(warehouse)) = (setting("uri"), setting("warehouse")) else {
                    tracing::warn!(connection = %name, "readableAsCatalog without uri or warehouse; skipped");
                    continue;
                };
                let keys = connection.spec.secret.as_ref().map(|s| &s.keys);
                let has_key = |key: &str| keys.is_some_and(|ks| ks.iter().any(|k| k == key));
                let credentials = if has_key("token") {
                    IcebergRestCredentials::Token
                } else if has_key("clientId") && has_key("clientSecret") {
                    IcebergRestCredentials::Client
                } else {
                    tracing::warn!(connection = %name, "readableAsCatalog iceberg-rest without token or clientId/clientSecret secret keys; skipped");
                    continue;
                };
                SourceCatalogKind::IcebergRest {
                    uri,
                    warehouse,
                    oauth_server_uri: setting("oauth2ServerUri"),
                    oauth_scope: setting("oauth2Scope"),
                    credentials,
                }
            }
            ConnectionType::Delta => {
                let (Some(uri), Some(s3_endpoint)) =
                    (setting("hiveMetastoreUri"), setting("s3Endpoint"))
                else {
                    tracing::warn!(connection = %name, "readableAsCatalog delta without hiveMetastoreUri or s3Endpoint; skipped");
                    continue;
                };
                let keys = connection.spec.secret.as_ref().map(|s| &s.keys);
                let has_key = |key: &str| keys.is_some_and(|ks| ks.iter().any(|k| k == key));
                if !(has_key("accessKey") && has_key("secretKey")) {
                    tracing::warn!(connection = %name, "readableAsCatalog delta without accessKey/secretKey secret keys; skipped");
                    continue;
                }
                SourceCatalogKind::Delta {
                    hive_metastore_uri: uri,
                    s3_endpoint,
                    s3_region: setting("s3Region").unwrap_or_else(|| "us-east-1".to_string()),
                }
            }
            other => {
                tracing::warn!(connection = %name, ?other, "readableAsCatalog of unsupported type; skipped");
                continue;
            }
        };
        catalogs.push(SourceCatalog { name, group, kind });
    }
    catalogs.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(catalogs)
}

/// The read-only Trino Iceberg REST catalog properties shared by a `readableAsCatalog`
/// connection and an external `Catalog` (#1895, #71): the connection's own OAuth credential
/// env vars and no static S3 keys.
fn iceberg_rest_properties(
    prefix: &str,
    uri: &str,
    warehouse: &str,
    oauth_server_uri: Option<&str>,
    oauth_scope: Option<&str>,
    credentials: &IcebergRestCredentials,
) -> String {
    let mut lines = vec![
        "connector.name=iceberg".to_string(),
        "iceberg.catalog.type=rest".to_string(),
        format!("iceberg.rest-catalog.uri={uri}"),
        format!("iceberg.rest-catalog.warehouse={warehouse}"),
        "iceberg.rest-catalog.security=OAUTH2".to_string(),
    ];
    match credentials {
        IcebergRestCredentials::Token => lines.push(format!(
            "iceberg.rest-catalog.oauth2.token=${{ENV:{prefix}TOKEN}}"
        )),
        IcebergRestCredentials::Client => {
            lines.push(format!(
                "iceberg.rest-catalog.oauth2.server-uri={}",
                oauth_server_uri.unwrap_or_default()
            ));
            lines.push(format!(
                "iceberg.rest-catalog.oauth2.credential=${{ENV:{prefix}CLIENTID}}:${{ENV:{prefix}CLIENTSECRET}}"
            ));
            if let Some(scope) = oauth_scope {
                lines.push(format!("iceberg.rest-catalog.oauth2.scope={scope}"));
            }
        }
    }
    lines.extend([
        "iceberg.rest-catalog.vended-credentials-enabled=true".to_string(),
        "iceberg.rest-catalog.view-endpoints-enabled=false".to_string(),
        "iceberg.rest-catalog.connection-timeout=5s".to_string(),
        "iceberg.rest-catalog.socket-timeout=10s".to_string(),
        "iceberg.rest-catalog.max-retries=1".to_string(),
        "iceberg.security=read_only".to_string(),
    ]);
    lines.join("\n")
}

/// Append one connection Secret env entry unless the Trino env list already has that name:
/// a connection can back both a `src_` catalog and an external `Catalog` (#71).
fn push_connection_env(
    env: &mut Vec<serde_json::Value>,
    connection_name: &str,
    key: &str,
    secret_key: &str,
) {
    let prefix = crate::crd::connection_env_prefix(connection_name);
    let name = format!("{prefix}{key}");
    if env
        .iter()
        .any(|entry| entry.get("name").and_then(serde_json::Value::as_str) == Some(&name))
    {
        return;
    }
    env.push(serde_json::json!({
        "name": name,
        "valueFrom": {
            "secretKeyRef": {
                "name": crate::crd::connection_secret_name(connection_name),
                "key": secret_key,
                "optional": true
            }
        }
    }));
}

/// Add the source catalogs to Trino's effective values: the catalog properties, the two
/// environment variables per connection and the file-access rules that close the catalog to
/// everyone but its group. Its two rules go first in `catalogs`, so no earlier rule (the administrators' `allow: all`) and not the catch-all opens the catalog; an error here fails the reconcile on purpose.
fn add_source_catalogs(
    values: &mut serde_json::Value,
    catalogs: &[SourceCatalog],
) -> Result<(), String> {
    if catalogs.is_empty() {
        return Ok(());
    }
    // Two sequential borrows, not two live ones: catalogs first, then env.
    let catalog_map = values
        .get_mut("catalogs")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| "the Trino values have no catalogs map".to_string())?;
    let mut rule_entries = Vec::new();
    for catalog in catalogs {
        let name = format!("src_{}", catalog.name.replace('-', "_"));
        let prefix = crate::crd::connection_env_prefix(&catalog.name);
        let properties = match &catalog.kind {
            SourceCatalogKind::Postgresql {
                host,
                port,
                database,
            } => format!(
                "connector.name=postgresql\nconnection-url=jdbc:postgresql://{host}:{port}/{database}\nconnection-user=${{ENV:{prefix}USER}}\nconnection-password=${{ENV:{prefix}PASSWORD}}"
            ),
            SourceCatalogKind::IcebergRest {
                uri,
                warehouse,
                oauth_server_uri,
                oauth_scope,
                credentials,
            } => iceberg_rest_properties(
                &prefix,
                uri,
                warehouse,
                oauth_server_uri.as_deref(),
                oauth_scope.as_deref(),
                credentials,
            ),
            SourceCatalogKind::Delta {
                hive_metastore_uri,
                s3_endpoint,
                s3_region,
            } => [
                "connector.name=delta_lake".to_string(),
                format!("hive.metastore.uri={hive_metastore_uri}"),
                "fs.s3.enabled=true".to_string(),
                format!("s3.endpoint={s3_endpoint}"),
                format!("s3.region={s3_region}"),
                "s3.path-style-access=true".to_string(),
                format!("s3.aws-access-key=${{ENV:{prefix}ACCESSKEY}}"),
                format!("s3.aws-secret-key=${{ENV:{prefix}SECRETKEY}}"),
                "delta.security=read_only".to_string(),
            ]
            .join("\n"),
        };
        catalog_map.insert(name.clone(), serde_json::json!(properties));
        rule_entries.push(serde_json::json!({
            "catalog": name, "group": format!("\\Q{}\\E", catalog.group), "allow": "read-only"
        }));
        rule_entries.push(serde_json::json!({"catalog": name, "allow": "none"}));
    }
    let env = values
        .get_mut("env")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| {
            "the Trino values have no env list; a source catalog needs its credentials".to_string()
        })?;
    for catalog in catalogs {
        match &catalog.kind {
            SourceCatalogKind::Postgresql { .. } => {
                push_connection_env(env, &catalog.name, "USER", "user");
                push_connection_env(env, &catalog.name, "PASSWORD", "password");
            }
            SourceCatalogKind::IcebergRest {
                credentials: IcebergRestCredentials::Token,
                ..
            } => push_connection_env(env, &catalog.name, "TOKEN", "token"),
            SourceCatalogKind::IcebergRest {
                credentials: IcebergRestCredentials::Client,
                ..
            } => {
                push_connection_env(env, &catalog.name, "CLIENTID", "clientId");
                push_connection_env(env, &catalog.name, "CLIENTSECRET", "clientSecret");
            }
            SourceCatalogKind::Delta { .. } => {
                push_connection_env(env, &catalog.name, "ACCESSKEY", "accessKey");
                push_connection_env(env, &catalog.name, "SECRETKEY", "secretKey");
            }
        }
    }

    let rules_text = values["accessControl"]["rules"]["rules.json"]
        .as_str()
        .ok_or_else(|| "the Trino identity overlay has no file access-control rules".to_string())?;
    let mut rules: serde_json::Value = serde_json::from_str(rules_text)
        .map_err(|e| format!("the Trino file access-control rules are not JSON: {e}"))?;
    let entries = rules
        .get_mut("catalogs")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| "the Trino file access-control rules have no catalogs list".to_string())?;
    let _catch_all = entries
        .iter()
        .rposition(|rule| rule == &serde_json::json!({"allow": "all"}))
        .ok_or_else(|| {
            "the Trino file access-control rules have no catch-all entry; refusing to render \
             a source catalog it would open"
                .to_string()
        })?;
    // First, not before the catch-all: Trino takes the first catalog rule that matches, and the
    // administrators' `allow: all` heads the list. A source catalog is read-only for its group
    // and closed to everyone else, administrators included (#1895).
    for (offset, entry) in rule_entries.into_iter().enumerate() {
        entries.insert(offset, entry);
    }
    values["accessControl"]["rules"]["rules.json"] = serde_json::json!(
        serde_json::to_string(&rules)
            .map_err(|e| format!("the Trino file access-control rules do not serialize: {e}"))?
    );
    Ok(())
}

/// The identity overlay's `warehouse` catalog properties with its warehouse name replaced.
fn catalog_properties(warehouse: &str, name: &str) -> Result<String, String> {
    const FROM: &str = "iceberg.rest-catalog.warehouse=warehouse";
    let to = format!("iceberg.rest-catalog.warehouse={name}");
    let mut rendered = String::with_capacity(warehouse.len() + name.len());
    let mut replaced = false;
    for segment in warehouse.split_inclusive('\n') {
        let (line, newline) = match segment.strip_suffix('\n') {
            Some(line) => (line, "\n"),
            None => (segment, ""),
        };
        if line == FROM {
            rendered.push_str(&to);
            rendered.push_str(newline);
            replaced = true;
        } else {
            rendered.push_str(segment);
        }
    }
    if !replaced {
        return Err(format!("the Trino warehouse catalog has no `{FROM}` line"));
    }
    Ok(rendered)
}

/// Add Ready `Catalog` resources to Trino's effective values: one Iceberg catalog per domain
/// (the identity overlay's `warehouse` block with its warehouse name replaced) and the file
/// access-control rules that close the catalog to everyone but the granted groups. An external
/// `Catalog` instead renders its referenced `Connection`'s read-only Iceberg REST properties
/// (never static S3 keys) and strict `read-only` rules placed before the administrators'
/// allow-all rule (#71).
///
/// Accepted limitation of file rules: Trino's file access control has only
/// `allow: all | read-only | none`, so for an internal catalog `write`/`create`/`manage`
/// collapse to `all` and `browse`/`select` to `read-only`. `spec.owner` alone grants no Trino
/// access: ownership is `manage_grants` in Lakekeeper and does not imply `select`. Full verb
/// precision waits for the OPA bridge slice.
fn add_catalog_domains(
    values: &mut serde_json::Value,
    domains: &[CatalogDomain],
) -> Result<(), String> {
    if domains.is_empty() {
        return Ok(());
    }
    let warehouse = values["catalogs"]["warehouse"]
        .as_str()
        .ok_or_else(|| "the Trino values have no warehouse catalog".to_string())?
        .to_string();
    let catalog_map = values
        .get_mut("catalogs")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| "the Trino values have no catalogs map".to_string())?;
    let mut external_blocks = Vec::new();
    let mut internal_blocks = Vec::new();
    let mut external_envs = Vec::new();
    for domain in domains {
        match &domain.kind {
            CatalogDomainKind::Internal => {
                catalog_map.insert(
                    domain.name.clone(),
                    serde_json::json!(catalog_properties(&warehouse, &domain.name)?),
                );
                let mut groups: std::collections::BTreeMap<&str, bool> =
                    std::collections::BTreeMap::new();
                for grant in &domain.grants {
                    let broad = matches!(
                        grant.verb,
                        DataVerb::Write | DataVerb::Create | DataVerb::Manage
                    );
                    *groups.entry(grant.group.as_str()).or_insert(false) |= broad;
                }
                let mut entries = Vec::new();
                for (group, broad) in groups {
                    entries.push(serde_json::json!({
                        "catalog": domain.name,
                        "group": format!("\\Q{}\\E", group),
                        "allow": if broad { "all" } else { "read-only" }
                    }));
                }
                entries.push(serde_json::json!({"catalog": domain.name, "allow": "none"}));
                internal_blocks.push(entries);
            }
            CatalogDomainKind::External {
                connection_name,
                uri,
                warehouse: external_warehouse,
                oauth_server_uri,
                oauth_scope,
                credentials,
            } => {
                let prefix = crate::crd::connection_env_prefix(connection_name);
                catalog_map.insert(
                    domain.name.clone(),
                    serde_json::json!(iceberg_rest_properties(
                        &prefix,
                        uri,
                        external_warehouse,
                        oauth_server_uri.as_deref(),
                        oauth_scope.as_deref(),
                        credentials,
                    )),
                );
                let mut entries = vec![serde_json::json!({
                    "catalog": domain.name,
                    "group": "stardelt-admins",
                    "allow": "read-only"
                })];
                let groups: std::collections::BTreeSet<&str> = domain
                    .grants
                    .iter()
                    .map(|grant| grant.group.as_str())
                    .collect();
                for group in groups {
                    if group == "stardelt-admins" {
                        continue;
                    }
                    entries.push(serde_json::json!({
                        "catalog": domain.name,
                        "group": format!("\\Q{}\\E", group),
                        "allow": "read-only"
                    }));
                }
                entries.push(serde_json::json!({"catalog": domain.name, "allow": "none"}));
                external_blocks.push(entries);
                external_envs.push((connection_name.clone(), credentials.clone()));
            }
        }
    }
    if !external_envs.is_empty() {
        let env = values
            .get_mut("env")
            .and_then(serde_json::Value::as_array_mut)
            .ok_or_else(|| {
                "the Trino values have no env list; an external catalog needs its credentials"
                    .to_string()
            })?;
        for (connection_name, credentials) in &external_envs {
            match credentials {
                IcebergRestCredentials::Token => {
                    push_connection_env(env, connection_name, "TOKEN", "token")
                }
                IcebergRestCredentials::Client => {
                    push_connection_env(env, connection_name, "CLIENTID", "clientId");
                    push_connection_env(env, connection_name, "CLIENTSECRET", "clientSecret");
                }
            }
        }
    }

    let rules_text = values["accessControl"]["rules"]["rules.json"]
        .as_str()
        .ok_or_else(|| "the Trino identity overlay has no file access-control rules".to_string())?;
    let mut rules: serde_json::Value = serde_json::from_str(rules_text)
        .map_err(|e| format!("the Trino file access-control rules are not JSON: {e}"))?;
    let entries = rules
        .get_mut("catalogs")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or_else(|| "the Trino file access-control rules have no catalogs list".to_string())?;
    let _catch_all = entries
        .iter()
        .rposition(|rule| rule == &serde_json::json!({"allow": "all"}))
        .ok_or_else(|| {
            "the Trino file access-control rules have no catch-all entry; refusing to render \
             a catalog it would open"
                .to_string()
        })?;
    let admins = entries
        .iter()
        .position(|rule| rule == &serde_json::json!({"group": "stardelt-admins", "allow": "all"}))
        .ok_or_else(|| {
            "the Trino file access-control rules have no stardelt-admins entry; refusing to \
             render a catalog it would close to administrators"
                .to_string()
        })?;
    // External rules go before the administrators' allow-all: the per-catalog admin rule gives
    // them `read-only`, never `all`, on the remote catalog (#71). Internal rules stay after the
    // administrators' allow-all, as before: administrators keep access, and a group not in
    // `spec.grants` is refused by the catalog's own `allow: none` rule before `system` and the
    // catch-all.
    let mut insert_at = admins;
    for block in external_blocks {
        let count = block.len();
        entries.splice(insert_at..insert_at, block);
        insert_at += count;
    }
    insert_at += 1; // skip the global administrators' allow-all
    for block in internal_blocks {
        let count = block.len();
        entries.splice(insert_at..insert_at, block);
        insert_at += count;
    }
    values["accessControl"]["rules"]["rules.json"] = serde_json::json!(
        serde_json::to_string(&rules)
            .map_err(|e| format!("the Trino file access-control rules do not serialize: {e}"))?
    );
    Ok(())
}

/// The effective values for one component: golden defaults, then the external
/// document, then the CR's inline `values` (see [`crate::values`] for the full
/// order; `set` is handed to Helm as `--set` and wins on Helm's side).
async fn resolve_component_values(
    ctx: &Context,
    overrides: &OverridesContext<'_>,
    component: &str,
) -> Result<serde_json::Value, String> {
    let external = match overrides.overrides.values_from.get(component) {
        Some(source) => Some(
            resolve_values_from(&ctx.client, overrides.scope_namespace, source)
                .await
                .map_err(|reason| format!("valuesFrom {component}: {reason}"))?,
        ),
        None => None,
    };
    let inline = overrides.overrides.values.get(component);
    let values = effective_values(component, overrides.profile, external.as_ref(), inline);
    // Merged last: the overlay is the security property, not a preference, so a CR cannot
    // silently put Trino back on the anonymous development default.
    let values = if overrides.identity {
        deep_merge(values, identity_values(component))
    } else {
        values
    };
    // The bus exists only with the streaming pillar; the golden Airflow values leave the address
    // empty so a batch-only platform renders no publish env (platform#595 parity).
    let values = if overrides.streaming {
        deep_merge(values, crate::values::streaming_values(component))
    } else {
        values
    };
    // The overlays that name a public host are only merged with an IdP (above), which is also
    // when the host exists; substitute the domain last so an override cannot smuggle a literal.
    let mut values = values;
    if overrides.identity
        && let Some(domain) = overrides.base_domain
    {
        crate::values::substitute_base_domain(&mut values, domain);
    }
    // The catalog overlay's issuer (see values/lakekeeper-identity.yaml): a literal, because the
    // operator installs no Reloader, so a ConfigMap reference would never roll the pod.
    if overrides.identity
        && let Some(issuer) = overrides.issuer
    {
        crate::values::substitute_issuer(&mut values, issuer);
    }
    // The coordinator reads the resource-group file once (D-op-3): the stamp is the change
    // signal, not a preference — it must not be an override the CR can set.
    if component == "trino"
        && overrides.identity
        && let Some(stamp) = overrides.trino_warehouses
    {
        values["coordinator"]["annotations"]["stardelt.io/trino-warehouses"] =
            serde_json::json!(stamp);
    }
    // #1895 slice B: a readable connection is a read-only source catalog. Only with the identity
    // overlay: without it Trino mounts no file access control and the catch-all would not exist
    // to close the catalog to non-members.
    if component == "trino" && overrides.identity {
        let namespace = overrides
            .scope_namespace
            .ok_or_else(|| "trino values need a namespace to read its connections".to_string())?;
        let catalogs = source_catalogs(&ctx.client, namespace).await?;
        add_source_catalogs(&mut values, &catalogs)?;
        let domains = catalog_domains(&ctx.client, namespace).await?;
        add_catalog_domains(&mut values, &domains)?;
    }
    // The effective values are otherwise invisible until something is applied, which makes
    // "why did it plan that?" unanswerable from the cluster. Debug rather than info: this is
    // a diagnostic, not an event.
    tracing::debug!(
        component,
        profile = ?overrides.profile,
        values = %values,
        "effective values"
    );
    Ok(values)
}

/// The profile as it appears in a status message.
fn profile_name(profile: Profile) -> &'static str {
    match profile {
        Profile::Starter | Profile::Demo => "starter",
        Profile::Enterprise | Profile::Full | Profile::Airgap => "enterprise",
    }
}

/// The identity contract's issuer, from ConfigMap `stardelt-identity` key `issuerUrl`, as the
/// cached store has it (#274 rule 5). `None` without an identity contract: sign-in is off and
/// the overlays do not apply.
fn identity_issuer(ctx: &Context, namespace: &str) -> Option<String> {
    ctx.identity
        .get(&ObjectRef::new(crate::identity::CONFIGMAP_NAME).within(namespace))
        .and_then(|cm| cm.data.clone())
        .and_then(|data| data.get("issuerUrl").cloned())
        .filter(|issuer| !issuer.is_empty())
}

/// The platform's rule for its identity overlay: ConfigMap `stardelt-identity` exists in the
/// namespace (stardelt-platform `Makefile`, target `trino:`). A `Lakehouse` has no identity
/// field of its own.
fn identity_contract_present(ctx: &Context, namespace: &str) -> bool {
    identity_issuer(ctx, namespace).is_some()
}

/// The change stamp of the resource-group file: ConfigMap `trino-warehouses` is written by
/// the access-sync CronJob only when its rendered text changes, so its `resourceVersion` is
/// stable while the file is.
async fn trino_warehouses_stamp(client: &Client, namespace: &str) -> Option<String> {
    Api::<ConfigMap>::namespaced(client.clone(), namespace)
        .get_opt("trino-warehouses")
        .await
        .ok()
        .flatten()
        .and_then(|cm| cm.metadata.resource_version)
}

/// The Secrets the identity overlay reads: the PKCS12 keystore (`trino-coordinator-tls`,
/// cert-manager writes it only once the certificate is issued), the coordinator↔worker shared
/// secret, the PASSWORD-authenticator file and the Iceberg catalog's own client. Without the key
/// material Trino would crash-loop, and a catalog with security=OAUTH2 and no credential is
/// refused at load time (operator#194), so their absence is a reason to wait, not to install
/// with an authenticator.
async fn trino_key_material_present(client: &Client, namespace: &str) -> bool {
    let secrets: Api<Secret> = Api::namespaced(client.clone(), namespace);
    for name in [
        "trino-coordinator-tls",
        "trino-internal-secret",
        "trino-password-db",
        "sp-catalog-trino",
    ] {
        if secrets.get_opt(name).await.ok().flatten().is_none() {
            return false;
        }
    }
    true
}

/// Whether a component's release may be applied now. Lakekeeper waits for its database and for
/// the permission store's; OpenFGA waits for its database; Trino waits for its key material once
/// the platform has an IdP.
fn release_ready(
    component: &str,
    database_ready: bool,
    openfga_ready: bool,
    trino_ready: bool,
) -> bool {
    match component {
        "lakekeeper" => database_ready && openfga_ready,
        "openfga" => openfga_ready,
        "trino" => trino_ready,
        _ => true,
    }
}

/// Whether the catalog may be applied in this pass. A new install waits for the permission
/// store's workloads: the chart's migration Job writes Lakekeeper's authorization model into
/// the store during the release, and `apply_plan` keeps applying after a component failed, so
/// the store's database being Ready is not enough (#1617). A catalog that was Ready keeps
/// reconciling while the store's workloads are down — a store outage fails the catalog closed,
/// it must not drop the catalog from the status or uninstall it.
fn catalog_may_apply(catalog_was_ready: bool, store_up: bool) -> bool {
    catalog_was_ready || store_up
}

/// Ready when every Deployment/StatefulSet of the release reports all replicas ready.
async fn workloads_ready(
    client: &Client,
    namespace: &str,
    release: &str,
) -> Result<(usize, usize), kube::Error> {
    let deployments: Api<Deployment> = Api::namespaced(client.clone(), namespace);
    let statefulsets: Api<StatefulSet> = Api::namespaced(client.clone(), namespace);

    let mut deployments_listed = deployments
        .list(&ListParams::default().labels(&format!("app.kubernetes.io/instance={release}")))
        .await?;
    let mut statefulsets_listed = statefulsets
        .list(&ListParams::default().labels(&format!("app.kubernetes.io/instance={release}")))
        .await?;
    if deployments_listed.items.is_empty() && statefulsets_listed.items.is_empty() {
        // The common label is not universal: JupyterHub's chart stamps
        // `release=<name>` on its workloads instead.
        deployments_listed = deployments
            .list(&ListParams::default().labels(&format!("release={release}")))
            .await?;
        statefulsets_listed = statefulsets
            .list(&ListParams::default().labels(&format!("release={release}")))
            .await?;
    }

    let mut ready = 0;
    let mut total = 0;
    let deployment_counts = deployments_listed.items.iter().map(|d| {
        (
            d.spec.replicas,
            d.status.as_ref().and_then(|s| s.ready_replicas),
        )
    });
    let statefulset_counts = statefulsets_listed.items.iter().map(|s| {
        (
            s.spec.replicas,
            s.status.as_ref().and_then(|s| s.ready_replicas),
        )
    });
    for (desired, current) in deployment_counts.chain(statefulset_counts) {
        total += 1;
        ready += usize::from(workload_ready(desired, current));
    }
    Ok((ready, total))
}

/// A workload is ready when it reports at least its desired replicas.
fn workload_ready(desired: Option<i32>, ready: Option<i32>) -> bool {
    ready.unwrap_or(0) >= desired.unwrap_or(1)
}

/// Ready when every workload of the release is; a release with no workloads at
/// all is not ready (no evidence that anything runs).
fn ready_from_counts(ready: usize, total: usize) -> bool {
    total > 0 && ready == total
}

/// Apply (or plan) a component plan, returning a truthful per-component status.
async fn apply_plan(
    ctx: &Context,
    namespace: &str,
    plan: &[ComponentPlan],
    overrides: &OverridesContext<'_>,
    dry_run: bool,
    adopt: bool,
    previous: &[ComponentStatus],
) -> PlanOutcome {
    warn_unknown_overrides(plan, overrides.overrides);

    let mut outcome = PlanOutcome {
        components: Vec::with_capacity(plan.len()),
        values_resolved: true,
    };

    for component in plan {
        let Some(chart) = component.chart else {
            outcome.components.push(ComponentStatus {
                name: component.name.to_string(),
                ready: false,
                message: Some("no adapter yet".into()),
                applied_hash: None,
            });
            continue;
        };

        let values = match resolve_component_values(ctx, overrides, component.name).await {
            Ok(values) => values,
            Err(message) => {
                tracing::warn!(component = component.name, %message, "values not resolved; component skipped");
                outcome.values_resolved = false;
                outcome.components.push(ComponentStatus {
                    name: component.name.to_string(),
                    ready: false,
                    message: Some(message),
                    applied_hash: None,
                });
                continue;
            }
        };

        // In-cluster addresses in the values name the namespace the release goes to; fill it in here,
        // where the namespace is known (a values file cannot know spec.namespace).
        let mut values = values;
        crate::values::substitute_namespace(&mut values, namespace);

        let release = HelmRelease {
            name: component.name.to_string(),
            chart: chart.to_string(),
            repo: chart_repo(chart).map(str::to_string),
            version: chart_version(chart).map(str::to_string),
            namespace: namespace.to_string(),
            dry_run,
            set: overrides
                .overrides
                .set
                .get(component.name)
                .cloned()
                .unwrap_or_default(),
            values: Some(values),
        };
        let fingerprint = release.fingerprint();

        // Unchanged component: same args and values as the last successful apply,
        // previously ready, and Helm still reports the release deployed — no new
        // revision is needed. Only for a real apply; a dry run plans every time.
        let unchanged = !dry_run
            && previous.iter().any(|p| {
                p.name == component.name
                    && p.ready
                    && p.applied_hash.as_deref() == Some(fingerprint.as_str())
            });
        if unchanged
            && matches!(ctx.helm.run(release.status_args(), None).await, Ok(out) if is_deployed(&out))
        {
            outcome.components.push(ComponentStatus {
                name: component.name.to_string(),
                ready: true,
                message: Some("unchanged".into()),
                applied_hash: Some(fingerprint),
            });
            continue;
        }

        // Adopt guard: never silently take over a release this operator did not
        // create. Releases it installed carry `OWNER_MARKER` in their history, so
        // they keep reconciling; `spec.adopt: true` is the opt-in for foreign ones.
        let foreign = !dry_run
            && !adopt
            && matches!(ctx.helm.run(release.history_args(), None).await, Ok(h) if !is_owned(&h));
        if foreign {
            outcome.components.push(ComponentStatus {
                name: component.name.to_string(),
                ready: false,
                message: Some(
                    "release exists and is not owned by this operator — set spec.adopt: true to take it over"
                        .into(),
                ),
                applied_hash: None,
            });
            continue;
        }

        // A release left `pending-*` by a killed Helm run (operator#613): every later upgrade is
        // refused with "another operation (install/upgrade/rollback) is in progress", so the
        // component never converges until a person runs `helm rollback`. Roll back to the last
        // revision that deployed; a release that never deployed is uninstalled instead (D18 keeps
        // its PVCs, the data). Only the leader runs this loop, and a dry run changes nothing.
        let mut recovered: Option<String> = None;
        if !dry_run
            && let Ok(status) = ctx.helm.run(release.status_args(), None).await
            && stuck_pending(&status)
        {
            let revision = match ctx.helm.run(release.history_args(), None).await {
                Ok(history) => last_deployed_revision(&history),
                Err(e) => {
                    tracing::warn!(
                        release = %release.name,
                        error = %e,
                        "could not read the history of a pending release"
                    );
                    None
                }
            };
            let recovery = match revision {
                Some(revision) => ctx
                    .helm
                    .run(release.rollback_args(revision), None)
                    .await
                    .map(|_| format!("rolled back to revision {revision}")),
                None => ctx
                    .helm
                    .run(release.uninstall_args(), None)
                    .await
                    .map(|_| "uninstalled a release that never deployed".to_string()),
            };
            match recovery {
                Ok(what) => {
                    tracing::warn!(
                        release = %release.name,
                        what = %what,
                        "recovered a release left pending by a killed helm run"
                    );
                    recovered = Some(what);
                }
                Err(e) => tracing::warn!(
                    release = %release.name,
                    error = %e,
                    "could not recover a release left pending"
                ),
            }
        }

        match ctx.helm.run(release.args(), release.values_yaml()).await {
            Ok(_) if dry_run => outcome.components.push(ComponentStatus {
                name: component.name.to_string(),
                ready: false,
                message: Some(format!(
                    "planned (dry-run, profile={})",
                    profile_name(overrides.profile)
                )),
                applied_hash: None,
            }),
            Ok(_) => {
                let note = recovered
                    .as_deref()
                    .map(|what| format!("{what}; "))
                    .unwrap_or_default();
                // The apply exited 0; the status tells the truth about the
                // workloads it left behind, not about Helm's exit code.
                let component_status =
                    match workloads_ready(&ctx.client, namespace, component.name).await {
                        Ok((ready, total)) => ComponentStatus {
                            name: component.name.to_string(),
                            ready: ready_from_counts(ready, total),
                            message: Some(format!("{note}{ready}/{total} workloads ready")),
                            applied_hash: Some(fingerprint),
                        },
                        Err(e) => ComponentStatus {
                            name: component.name.to_string(),
                            ready: false,
                            message: Some(format!("{note}{e}")),
                            applied_hash: None,
                        },
                    };
                outcome.components.push(component_status);
            }
            Err(e) => {
                tracing::warn!(component = component.name, error = %e, "apply failed");
                outcome.components.push(ComponentStatus {
                    name: component.name.to_string(),
                    ready: false,
                    message: Some(e.to_string()),
                    applied_hash: None,
                });
            }
        }
    }

    outcome
}

fn phase(dry_run: bool, outcome: &PlanOutcome) -> &'static str {
    if !outcome.values_resolved {
        // An admin error (a missing or malformed values source) will not fix
        // itself, unlike a transient apply failure.
        "Degraded"
    } else if dry_run {
        "Planned"
    } else if outcome.components.iter().all(|c| c.ready) {
        "Ready"
    } else {
        "Progressing"
    }
}

/// The Ready condition's message: the components still waiting, first three, in apply order.
fn waiting_message(outcome: &PlanOutcome) -> Option<String> {
    let waiting: Vec<_> = outcome.components.iter().filter(|c| !c.ready).collect();
    if waiting.is_empty() {
        return None;
    }
    let shown: Vec<String> = waiting
        .iter()
        .take(3)
        .map(|c| {
            format!(
                "{}: {}",
                c.name,
                c.message.as_deref().unwrap_or("not ready")
            )
        })
        .collect();
    let more = if waiting.len() > 3 {
        format!(" (+{} more)", waiting.len() - 3)
    } else {
        String::new()
    };
    Some(format!(
        "waiting for {} of {} components — {}{}",
        waiting.len(),
        outcome.components.len(),
        shown.join("; "),
        more
    ))
}

/// `PillarsReady` (#1735): every enabled optional pillar is ready. `None` when the plan has no
/// pillar at all. It never changes `Ready`: sign-in, the catalog, query and Nova are what a person
/// needs first, and a failing optional chart is reported here instead of holding the platform.
fn pillars_condition(
    pillars: &[ComponentStatus],
    previous: Option<&Condition>,
    generation: Option<i64>,
    now: &str,
) -> Option<Condition> {
    if pillars.is_empty() {
        return None;
    }
    let waiting: Vec<&ComponentStatus> = pillars.iter().filter(|c| !c.ready).collect();
    let seen = previous.map(std::slice::from_ref).unwrap_or(&[]);
    if waiting.is_empty() {
        return Some(crate::conditions::set_condition(
            seen,
            "PillarsReady",
            "True",
            "AllReady",
            Some(format!(
                "all {} optional pillar(s) are ready",
                pillars.len()
            )),
            generation,
            now,
        ));
    }
    let shown: Vec<String> = waiting
        .iter()
        .take(3)
        .map(|c| match &c.message {
            Some(message) => format!("{}: {}", c.name, message),
            None => c.name.clone(),
        })
        .collect();
    Some(crate::conditions::set_condition(
        seen,
        "PillarsReady",
        "False",
        "PillarNotReady",
        Some(format!(
            "{} of {} optional pillar(s) not ready — {}",
            waiting.len(),
            pillars.len(),
            shown.join("; ")
        )),
        generation,
        now,
    ))
}

/// `IdentityPlugged`, `SecretsPlugged` and `MonitoringPlugged` (stardelt/stardelt#62):
/// `spec.profile: enterprise` says the enterprise owns sign-in, secrets and the Prometheus
/// that scrapes the metrics. Each layer that is not the enterprise's own gets a `False`
/// condition naming the field to change, so an install says what it is rather than failing a
/// pod later. The monitoring row is the `ServiceMonitor` switch; `MonitoringCRDsMissing`
/// (written later, from `crate::monitoring::condition`) still reports whether the CRDs exist.
/// `starter` and its deprecated alias `demo` get no condition: their starters are the
/// platform's own. No cluster is read here; this is the spec's own answer.
fn plugs_conditions(
    spec: &PlatformInstanceSpec,
    existing: &[Condition],
    generation: Option<i64>,
    now: &str,
) -> Vec<Condition> {
    if !matches!(
        spec.profile,
        Profile::Enterprise | Profile::Full | Profile::Airgap
    ) {
        return Vec::new();
    }
    let identity_plugged = matches!(&spec.identity.mode, IdentityMode::External);
    let identity = crate::conditions::set_condition(
        existing,
        "IdentityPlugged",
        if identity_plugged { "True" } else { "False" },
        if identity_plugged {
            "ExternalProvider"
        } else {
            "NotExternal"
        },
        Some(if identity_plugged {
            "sign-in is the enterprise's own OIDC provider (spec.identity.mode: external)"
                .to_string()
        } else {
            "spec.profile enterprise expects spec.identity.mode: external with issuerUrl, \
             tokenEndpoint and jwksUri; this instance would install and run Keycloak itself"
                .to_string()
        }),
        generation,
        now,
    );
    let secrets_plugged =
        matches!(&spec.secrets.mode, SecretsMode::External) && spec.secrets.external.is_some();
    let secrets = crate::conditions::set_condition(
        existing,
        "SecretsPlugged",
        if secrets_plugged { "True" } else { "False" },
        if secrets_plugged {
            "ExternalStore"
        } else {
            "NotExternal"
        },
        Some(if secrets_plugged {
            "connection credentials come from the enterprise's own store \
             (spec.secrets.mode: external)"
                .to_string()
        } else {
            "spec.profile enterprise expects spec.secrets.mode: external with \
             spec.secrets.external.provider; this instance keeps the platform's own store or \
             plain Kubernetes Secrets"
                .to_string()
        }),
        generation,
        now,
    );
    let monitoring_plugged = spec.monitoring.enabled;
    let monitoring = crate::conditions::set_condition(
        existing,
        "MonitoringPlugged",
        if monitoring_plugged { "True" } else { "False" },
        if monitoring_plugged {
            "CustomerPrometheus"
        } else {
            "NotEnabled"
        },
        Some(if monitoring_plugged {
            "the enterprise's own Prometheus selects the components' ServiceMonitors \
             (spec.monitoring.enabled: true)"
                .to_string()
        } else {
            "spec.profile enterprise expects spec.monitoring.enabled: true with \
             spec.monitoring.labels for the enterprise's Prometheus; this instance exposes \
             metrics that nothing scrapes"
                .to_string()
        }),
        generation,
        now,
    );
    vec![identity, secrets, monitoring]
}

/// The object-store plug for a `Lakehouse` in an enterprise profile: `spec.storage` is the
/// enterprise's own S3-compatible endpoint (`byoS3`) instead of the starter SeaweedFS (#62).
fn storage_plug_condition(
    spec: &crate::crd::LakehouseSpec,
    existing: &[Condition],
    generation: Option<i64>,
    now: &str,
) -> Option<Condition> {
    if !matches!(
        spec.profile,
        Profile::Enterprise | Profile::Full | Profile::Airgap
    ) {
        return None;
    }
    let plugged = matches!(spec.storage.implementation, StorageImpl::ByoS3);
    Some(crate::conditions::set_condition(
        existing,
        "StoragePlugged",
        if plugged { "True" } else { "False" },
        if plugged { "ByoS3" } else { "StarterStorage" },
        Some(if plugged {
            "the object store is the enterprise's own S3-compatible endpoint \
             (spec.storage.implementation: byoS3)"
                .to_string()
        } else {
            "spec.profile enterprise expects spec.storage.implementation: byoS3; \
             this Lakehouse would install its own SeaweedFS"
                .to_string()
        }),
        generation,
        now,
    ))
}

/// Write one Lakehouse status. A merge patch: conditions and components are
/// replaced wholesale, the rest of the status is left alone.
async fn patch_lakehouse_status(
    ctx: &Context,
    lh: &Lakehouse,
    status: LakehouseStatus,
) -> Result<(), kube::Error> {
    let api: Api<Lakehouse> = match lh.namespace() {
        Some(ns) => Api::namespaced(ctx.client.clone(), &ns),
        None => Api::all(ctx.client.clone()),
    };
    api.patch_status(
        &lh.name_any(),
        &PatchParams::default(),
        &Patch::Merge(json!({ "status": status })),
    )
    .await?;
    crate::metrics::record_status_write("lakehouse");
    Ok(())
}

/// Finalizer that keeps a `Lakehouse` around until its releases are uninstalled
/// (wave 3a-ii, decision D18).
const LAKEHOUSE_FINALIZER: &str = "stardelt.io/lakehouse-deletion";

/// Finalizer that keeps a `PlatformInstance` around until the releases it owns are
/// uninstalled (D18, epic#55 definition of done 3).
const PLATFORM_FINALIZER: &str = "stardelt.io/platform-instance-deletion";

/// Controllers every instance shares, and whose objects must outlive it. A delete never
/// uninstalls them: the CNPG operator manages the databases whose data is retained, External
/// Secrets owns the ClusterSecretStores and synced Secrets that outlive the instance, and the
/// barman-cloud plugin owns the `ObjectStore` CRD and the six stores a retained `Cluster` names
/// (D18; uninstalling it would silently stop the backups of data that is kept).
const PLATFORM_SHARED_RELEASES: [&str; 3] = ["cnpg", "external-secrets", "barman-cloud"];

/// Label the SeaweedFS chart puts on its three data PVCs. Only volumes carrying
/// it are ever deleted; another release's volumes in the same namespace are
/// never touched.
const SEAWEEDFS_VOLUME_SELECTOR: &str = "app.kubernetes.io/instance=seaweedfs";

fn lakehouse_api(ctx: &Context, lh: &Lakehouse) -> Api<Lakehouse> {
    match lh.namespace() {
        Some(ns) => Api::namespaced(ctx.client.clone(), &ns),
        None => Api::all(ctx.client.clone()),
    }
}

/// Replace `metadata.finalizers` with exactly `finalizers` (a merge patch
/// replaces the whole list, so it never appends a duplicate).
async fn patch_lakehouse_finalizers(
    ctx: &Context,
    lh: &Lakehouse,
    finalizers: Vec<String>,
) -> Result<(), kube::Error> {
    lakehouse_api(ctx, lh)
        .patch(
            &lh.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({ "metadata": { "finalizers": finalizers } })),
        )
        .await?;
    Ok(())
}

/// Add the deletion finalizer when it is missing; a resource that already
/// carries it is not patched again.
async fn ensure_lakehouse_finalizer(ctx: &Context, lh: &Lakehouse) -> Result<(), kube::Error> {
    if lh.finalizers().iter().any(|f| f == LAKEHOUSE_FINALIZER) {
        return Ok(());
    }
    let mut finalizers = lh.finalizers().to_vec();
    finalizers.push(LAKEHOUSE_FINALIZER.to_string());
    patch_lakehouse_finalizers(ctx, lh, finalizers).await
}

/// Remove the deletion finalizer so the API server can finish the deletion.
async fn remove_lakehouse_finalizer(ctx: &Context, lh: &Lakehouse) -> Result<(), kube::Error> {
    if !lh.finalizers().iter().any(|f| f == LAKEHOUSE_FINALIZER) {
        return Ok(());
    }
    let finalizers: Vec<String> = lh
        .finalizers()
        .iter()
        .filter(|f| *f != LAKEHOUSE_FINALIZER)
        .cloned()
        .collect();
    patch_lakehouse_finalizers(ctx, lh, finalizers).await
}

fn platform_api(ctx: &Context) -> Api<PlatformInstance> {
    Api::all(ctx.client.clone())
}

/// Replace `metadata.finalizers` with exactly `finalizers` (a merge patch replaces the whole
/// list, so it never appends a duplicate).
async fn patch_platform_finalizers(
    ctx: &Context,
    instance: &PlatformInstance,
    finalizers: Vec<String>,
) -> Result<(), kube::Error> {
    platform_api(ctx)
        .patch(
            &instance.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({ "metadata": { "finalizers": finalizers } })),
        )
        .await?;
    Ok(())
}

async fn ensure_platform_finalizer(
    ctx: &Context,
    instance: &PlatformInstance,
) -> Result<(), kube::Error> {
    if instance
        .finalizers()
        .iter()
        .any(|f| f == PLATFORM_FINALIZER)
    {
        return Ok(());
    }
    let mut finalizers = instance.finalizers().to_vec();
    finalizers.push(PLATFORM_FINALIZER.to_string());
    patch_platform_finalizers(ctx, instance, finalizers).await
}

async fn remove_platform_finalizer(
    ctx: &Context,
    instance: &PlatformInstance,
) -> Result<(), kube::Error> {
    if !instance
        .finalizers()
        .iter()
        .any(|f| f == PLATFORM_FINALIZER)
    {
        return Ok(());
    }
    let finalizers: Vec<String> = instance
        .finalizers()
        .iter()
        .filter(|f| *f != PLATFORM_FINALIZER)
        .cloned()
        .collect();
    patch_platform_finalizers(ctx, instance, finalizers).await
}

/// Delete a named object, treating `404` as success. A `Delete` is not atomic:
/// after a partial run the next reconcile starts from the top, and the objects
/// removed before the failure must not stop it.
pub(crate) async fn delete_ignoring_not_found<K>(
    api: &Api<K>,
    name: &str,
) -> Result<(), kube::Error>
where
    K: Clone + serde::de::DeserializeOwned + std::fmt::Debug,
{
    match api.delete(name, &DeleteParams::default()).await {
        Ok(_) => Ok(()),
        Err(kube::Error::Api(e)) if e.code == 404 => Ok(()),
        Err(e) => Err(e),
    }
}

/// Remove the data of a `Lakehouse` (`deletionPolicy: Delete`, wave 3a-iii):
/// the SeaweedFS PVCs that Helm leaves behind on uninstall, then the catalog
/// CNPG `Cluster`, whose own PVC goes through its ownerReference and the
/// storage class's reclaim policy. `delete_object_store` is false for BYO S3:
/// that storage is not ours, so no volume is listed or deleted. The S3 Secrets
/// hold credentials, not data, and stay.
async fn delete_lakehouse_data(
    ctx: &Context,
    namespace: &str,
    delete_object_store: bool,
) -> Result<(), kube::Error> {
    if delete_object_store {
        let pvcs: Api<PersistentVolumeClaim> = Api::namespaced(ctx.client.clone(), namespace);
        let params = ListParams {
            label_selector: Some(SEAWEEDFS_VOLUME_SELECTOR.to_string()),
            ..Default::default()
        };
        for pvc in pvcs.list(&params).await?.items {
            let name = pvc.name_any();
            delete_ignoring_not_found(&pvcs, &name).await?;
            tracing::info!(pvc = %name, %namespace, "object-store volume deleted");
        }
    }
    let clusters: Api<kube::api::DynamicObject> =
        Api::namespaced_with(ctx.client.clone(), namespace, &cnpg_cluster_resource());
    delete_ignoring_not_found(&clusters, CATALOG_CLUSTER).await?;
    tracing::info!(cluster = CATALOG_CLUSTER, %namespace, "catalog database deleted");
    Ok(())
}

/// Deletion path of a `Lakehouse` (waves 3a-ii and 3a-iii). The finalizer keeps
/// the resource visible until this returns, so it is called before any planning
/// or status.
///
/// `Retain` (the default) uninstalls the releases this operator owns in the
/// reverse of the apply order — query, catalog, storage — and leaves every
/// data-bearing object alone: the catalog CNPG `Cluster` (its deletion would take
/// its PVC with it), the S3 Secrets and the StatefulSet PVCs. The discovery
/// ConfigMap disappears through its ownerReference once the finalizer is removed.
/// `Delete` runs the same uninstalls and then [`delete_lakehouse_data`]; `404`s
/// are tolerated so a retry after a partial failure completes the rest.
async fn delete_lakehouse(lh: &Lakehouse, ctx: &Context) -> Result<Action, kube::Error> {
    let name = lh.name_any();
    let namespace = lh.namespace().unwrap_or_else(|| "default".into());

    if lh.spec.dry_run {
        // A dry-run resource never applied anything, so it owns no data to
        // delete, even with `deletionPolicy: Delete`.
        tracing::info!(
            lakehouse = %name,
            "dry-run Lakehouse deleted; nothing was applied to the cluster"
        );
        remove_lakehouse_finalizer(ctx, lh).await?;
        return Ok(Action::await_change());
    }

    for component in plan_lakehouse(&lh.spec).iter().rev() {
        let Some(chart) = component.chart else {
            // No adapter, so this operator never installed it.
            continue;
        };
        let release = HelmRelease {
            name: component.name.to_string(),
            chart: chart.to_string(),
            repo: chart_repo(chart).map(str::to_string),
            version: chart_version(chart).map(str::to_string),
            namespace: namespace.clone(),
            dry_run: false,
            set: Default::default(),
            values: None,
        };
        // Never uninstall a release this operator did not create. A history that
        // cannot be read is not treated as foreign: `helm uninstall
        // --ignore-not-found` deals with a release that does not exist.
        let foreign = !lh.spec.adopt
            && matches!(
                ctx.helm.run(release.history_args(), None).await,
                Ok(history) if !is_owned(&history)
            );
        if foreign {
            tracing::info!(
                lakehouse = %name,
                component = component.name,
                "release is not owned by this operator; leaving it alone"
            );
            continue;
        }
        if let Err(e) = ctx.helm.run(release.uninstall_args(), None).await {
            // Keep the finalizer; the next reconcile retries the whole reverse
            // order. `--ignore-not-found` makes the already-removed ones no-ops.
            tracing::warn!(
                lakehouse = %name,
                component = component.name,
                error = %e,
                "uninstall failed; keeping the finalizer"
            );
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
        tracing::info!(
            lakehouse = %name,
            component = component.name,
            "release uninstalled"
        );
    }

    if lh.spec.deletion_policy == DeletionPolicy::Delete {
        // The data goes only once every release is gone, so nothing is left
        // running against volumes that disappear. A failure keeps the finalizer
        // and the next reconcile retries from the top; 404s are success.
        let delete_object_store = lh.spec.storage.implementation == StorageImpl::Seaweedfs;
        if let Err(e) = delete_lakehouse_data(ctx, &namespace, delete_object_store).await {
            tracing::warn!(
                lakehouse = %name,
                error = %e,
                "data deletion failed; keeping the finalizer"
            );
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
    }

    remove_lakehouse_finalizer(ctx, lh).await?;
    match lh.spec.deletion_policy {
        DeletionPolicy::Retain => tracing::info!(
            lakehouse = %name,
            "releases uninstalled; data retained (deletionPolicy Retain)"
        ),
        DeletionPolicy::Delete => tracing::info!(
            lakehouse = %name,
            "releases uninstalled and data deleted (deletionPolicy Delete)"
        ),
    }
    Ok(Action::await_change())
}

/// Deletion path of a `PlatformInstance` (D18, epic#55 definition of done 3). The finalizer
/// keeps the resource visible until the releases this operator owns are uninstalled in the
/// reverse of the apply order. Two releases are shared cluster-scoped controllers and are
/// skipped. Data is never touched: the CNPG `Cluster`s, their PVCs, every Secret and the
/// object store stay. A release whose history lacks the operator's marker is not ours (the
/// lab's Makefile install) and is left alone.
async fn delete_platform(
    instance: &PlatformInstance,
    ctx: &Context,
) -> Result<Action, kube::Error> {
    let name = instance.name_any();
    let namespace = instance.spec.namespace.clone();
    let compute = crate::spark::compute_namespace(&namespace);

    if instance.spec.dry_run {
        tracing::info!(
            instance = %name,
            "dry-run PlatformInstance deleted; nothing was applied to the cluster"
        );
        remove_platform_finalizer(ctx, instance).await?;
        return Ok(Action::await_change());
    }

    for component in plan_platform(&instance.spec)
        .into_iter()
        .chain(plan_pillars(&instance.spec))
        .rev()
    {
        if PLATFORM_SHARED_RELEASES.contains(&component.name) {
            tracing::info!(
                instance = %name,
                component = component.name,
                "shared cluster-scoped controller; left installed"
            );
            continue;
        }
        let Some(chart) = component.chart else {
            // No adapter, so this operator never installed it.
            continue;
        };
        let release = HelmRelease {
            name: component.name.to_string(),
            chart: chart.to_string(),
            repo: chart_repo(chart).map(str::to_string),
            version: chart_version(chart).map(str::to_string),
            namespace: namespace.clone(),
            dry_run: false,
            set: Default::default(),
            values: None,
        };
        let foreign = matches!(
            ctx.helm.run(release.history_args(), None).await,
            Ok(history) if !is_owned(&history)
        );
        if foreign {
            tracing::info!(
                instance = %name,
                component = component.name,
                "release is not owned by this operator; leaving it alone"
            );
            continue;
        }
        if let Err(e) = ctx.helm.run(release.uninstall_args(), None).await {
            tracing::warn!(
                instance = %name,
                component = component.name,
                error = %e,
                "uninstall failed; keeping the finalizer"
            );
            return Ok(Action::requeue(Duration::from_secs(30)));
        }
        tracing::info!(instance = %name, component = component.name, "release uninstalled");
    }

    // The cluster-scoped objects this instance created, whose names carry its namespace. The
    // guard *policies* are shared by every `PlatformInstance` on the cluster (one policy, one
    // binding per namespace) and the namespace holds the data: neither is deleted here. The
    // install script (#2532) removes the policies at the end of an install's life.
    let reviewer = crate::nova::token_reviewer_name(&namespace);
    delete_ignoring_not_found(&Api::<ClusterRole>::all(ctx.client.clone()), &reviewer).await?;
    delete_ignoring_not_found(
        &Api::<ClusterRoleBinding>::all(ctx.client.clone()),
        &reviewer,
    )
    .await?;
    for binding in [
        crate::spark::stream_pod_guard_binding(&namespace),
        crate::spark::stream_config_map_guard_binding(&namespace),
        crate::spark::batch_pod_guard_binding(&namespace),
        crate::spark::batch_config_map_guard_binding(&namespace),
        crate::spark::stream_pod_guard_binding(&compute),
        crate::spark::stream_config_map_guard_binding(&compute),
        crate::spark::batch_pod_guard_binding(&compute),
        crate::spark::batch_config_map_guard_binding(&compute),
        crate::nova::pod_label_binding(&namespace),
        crate::nova::replica_set_label_binding(&namespace),
    ] {
        if let Some(binding) = binding.metadata.name {
            delete_ignoring_not_found(
                &Api::<ValidatingAdmissionPolicyBinding>::all(ctx.client.clone()),
                &binding,
            )
            .await?;
        }
    }

    remove_platform_finalizer(ctx, instance).await?;
    tracing::info!(instance = %name, "releases uninstalled; data retained (D18)");
    Ok(Action::await_change())
}

/// The CNPG operator's own Deployment. A stop never scales it (operator#64): it is the
/// controller that processes `cnpg.io/hibernation` on the databases, and it is not in the
/// data path, so leaving it at one keeps the databases managed.
const CNPG_OPERATOR_DEPLOYMENT: &str = "cnpg-cloudnative-pg";

/// Stop a `Lakehouse` (operator#64): scale every workload the releases rendered to zero,
/// hibernate the namespace's CNPG databases and report `Stopped`. The replica counts are
/// recorded in [`stop::PREVIOUS_REPLICAS`] the first time, so an unstop restores them.
///
/// Exactly three things happen: the annotation (once), the scale-down, and the status. No
/// plan is applied and no Helm release is upgraded, so the pods stay down.
async fn stop_lakehouse(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Result<Action, kube::Error> {
    let name = lh.name_any();
    let annotation = lh
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(stop::PREVIOUS_REPLICAS));
    let (workloads, fresh) = stop_workloads(
        ctx,
        &plan_lakehouse(&lh.spec),
        namespace,
        annotation.map(String::as_str),
        &resource_name("Lakehouse", &name),
    )
    .await?;
    if fresh && workloads.is_empty() {
        tracing::info!(
            lakehouse = %name,
            %namespace,
            "stopped; no workload was ever applied, so nothing was scaled"
        );
        return write_stopped_status(ctx, lh).await;
    }
    if fresh {
        let mut annotations = serde_json::Map::new();
        annotations.insert(
            stop::PREVIOUS_REPLICAS.to_string(),
            json!(stop::annotation_value(&workloads)),
        );
        lakehouse_api(ctx, lh)
            .patch(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({ "metadata": { "annotations": annotations } })),
            )
            .await?;
    }
    for (kind, workload, _) in &workloads {
        scale_workload(ctx, namespace, kind, workload, 0).await?;
    }
    set_hibernation(ctx, namespace, &[CATALOG_CLUSTER, "openfga-pg"], true).await?;
    write_stopped_status(ctx, lh).await
}

/// Undo a stop (operator#64): restore the recorded replica counts, drop the hibernation
/// annotation and the record. The caller falls through to the normal reconcile, which
/// re-applies the releases and reports the real phase.
async fn restore_lakehouse(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Result<(), kube::Error> {
    let name = lh.name_any();
    let annotation = lh
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(stop::PREVIOUS_REPLICAS))
        .cloned()
        .unwrap_or_default();
    restore_workloads(
        ctx,
        namespace,
        &[CATALOG_CLUSTER, "openfga-pg"],
        &annotation,
        &resource_name("Lakehouse", &name),
    )
    .await?;
    let mut annotations = serde_json::Map::new();
    annotations.insert(stop::PREVIOUS_REPLICAS.to_string(), serde_json::Value::Null);
    lakehouse_api(ctx, lh)
        .patch(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "metadata": { "annotations": annotations } })),
        )
        .await?;
    Ok(())
}

/// Name a resource the way an error message should: `Lakehouse 'main'`.
fn resource_name(kind: &str, name: &str) -> String {
    format!("{kind} '{name}'")
}

/// The workloads a stop touches, and whether the caller still has to record their replica
/// counts: the annotation when the resource was stopped before (idempotent), otherwise a
/// fresh discovery of what the plan's installed releases rendered. `plan` must already omit
/// the releases a stop never touches (the CNPG operator, for a `PlatformInstance`).
async fn stop_workloads(
    ctx: &Context,
    plan: &[ComponentPlan],
    namespace: &str,
    record: Option<&str>,
    resource: &str,
) -> Result<(Vec<(String, String, i32)>, bool), kube::Error> {
    match record {
        Some(record) => Ok((recorded_workloads(record, resource)?, false)),
        None => Ok((discover_workloads(ctx, plan, namespace).await?, true)),
    }
}

/// Undo a stop: restore the recorded replica counts and lift the hibernation annotation.
/// The caller removes the record itself, since the annotation lives on its own API type.
async fn restore_workloads(
    ctx: &Context,
    namespace: &str,
    clusters: &[&str],
    record: &str,
    resource: &str,
) -> Result<(), kube::Error> {
    for (kind, workload, replicas) in recorded_workloads(record, resource)? {
        scale_workload(ctx, namespace, &kind, &workload, replicas).await?;
    }
    set_hibernation(ctx, namespace, clusters, false).await
}

/// The replica counts recorded in the annotation, minus the CNPG operator's Deployment: a
/// stop never scales it, even when an older record happens to name it.
fn recorded_workloads(
    annotation: &str,
    resource: &str,
) -> Result<Vec<(String, String, i32)>, kube::Error> {
    let workloads = invalid_input(stop::recorded(annotation), resource)?;
    Ok(workloads
        .into_iter()
        .filter(|(kind, name, _)| !(kind == "Deployment" && name == CNPG_OPERATOR_DEPLOYMENT))
        .collect())
}

/// Turn a malformed annotation into the reconcile's error, naming the resource and the key
/// to fix.
fn invalid_input<T>(result: anyhow::Result<T>, resource: &str) -> Result<T, kube::Error> {
    result.map_err(|error| kube::Error::Service(anyhow::anyhow!("{resource}: {error}").into()))
}

/// The Deployments and StatefulSets the installed releases rendered, with the replica count
/// each one runs right now (absent `spec.replicas` means 1). A release `helm get manifest`
/// cannot read is not installed: skipped. A workload that does not exist is skipped too.
async fn discover_workloads(
    ctx: &Context,
    plan: &[ComponentPlan],
    namespace: &str,
) -> Result<Vec<(String, String, i32)>, kube::Error> {
    let deployments: Api<Deployment> = Api::namespaced(ctx.client.clone(), namespace);
    let statefulsets: Api<StatefulSet> = Api::namespaced(ctx.client.clone(), namespace);
    let mut workloads = Vec::new();
    for component in plan {
        if component.chart.is_none() {
            // No adapter, so this operator never installed it.
            continue;
        }
        let manifest = match ctx
            .helm
            .run(manifest_args(component.name, namespace), None)
            .await
        {
            Ok(manifest) => manifest,
            Err(error) => {
                tracing::debug!(
                    release = component.name,
                    %namespace,
                    %error,
                    "no release manifest; the release is not installed"
                );
                continue;
            }
        };
        let rendered = rendered_workloads(&manifest).map_err(|error| {
            kube::Error::Service(
                anyhow::anyhow!(
                    "helm manifest of '{}' is not parseable: {error}",
                    component.name
                )
                .into(),
            )
        })?;
        for workload in rendered {
            let replicas = if workload.kind == "Deployment" {
                deployments
                    .get_opt(&workload.name)
                    .await?
                    .map(|deployment| deployment.spec.replicas.unwrap_or(1))
            } else {
                statefulsets
                    .get_opt(&workload.name)
                    .await?
                    .map(|statefulset| statefulset.spec.replicas.unwrap_or(1))
            };
            if let Some(replicas) = replicas {
                workloads.push((workload.kind, workload.name, replicas));
            }
        }
    }
    Ok(workloads)
}

/// Set `spec.replicas` on one Deployment or StatefulSet by kind.
async fn scale_workload(
    ctx: &Context,
    namespace: &str,
    kind: &str,
    name: &str,
    replicas: i32,
) -> Result<(), kube::Error> {
    let patch = json!({ "spec": { "replicas": replicas } });
    if kind == "Deployment" {
        let deployments: Api<Deployment> = Api::namespaced(ctx.client.clone(), namespace);
        deployments
            .patch(name, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
    } else {
        let statefulsets: Api<StatefulSet> = Api::namespaced(ctx.client.clone(), namespace);
        statefulsets
            .patch(name, &PatchParams::default(), &Patch::Merge(patch))
            .await?;
    }
    Ok(())
}

/// Set `spec.suspend` on the four CronJobs that read the platform databases: suspended while
/// a `PlatformInstance` is stopped and unsuspended when it is restored, so they do not fail
/// against hibernated Clusters. A CronJob that does not exist (a pillar or install without it)
/// is skipped.
async fn set_platform_cronjobs_suspended(
    ctx: &Context,
    namespace: &str,
    suspend: bool,
) -> Result<(), kube::Error> {
    let cronjobs: Api<CronJob> = Api::namespaced(ctx.client.clone(), namespace);
    for name in PLATFORM_STOP_CRONJOBS {
        match cronjobs
            .patch(
                name,
                &PatchParams::default(),
                &Patch::Merge(json!({ "spec": { "suspend": suspend } })),
            )
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(error)) if error.code == 404 => {
                tracing::debug!(%namespace, cronjob = name, "no CronJob to suspend");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Set (or, with `false`, remove) CloudNative-PG's hibernation annotation on `clusters`.
/// A Cluster that does not exist yet is skipped.
async fn set_hibernation(
    ctx: &Context,
    namespace: &str,
    clusters: &[&str],
    hibernate: bool,
) -> Result<(), kube::Error> {
    let clusters_api: Api<kube::api::DynamicObject> =
        Api::namespaced_with(ctx.client.clone(), namespace, &cnpg_cluster_resource());
    let value = if hibernate {
        json!("true")
    } else {
        serde_json::Value::Null
    };
    for cluster in clusters {
        let mut annotations = serde_json::Map::new();
        annotations.insert(stop::HIBERNATION.to_string(), value.clone());
        let patch = json!({ "metadata": { "annotations": annotations } });
        match clusters_api
            .patch(cluster, &PatchParams::default(), &Patch::Merge(patch))
            .await
        {
            Ok(_) => {}
            Err(kube::Error::Api(error)) if error.code == 404 => {
                tracing::debug!(%namespace, cluster, "no CNPG Cluster to hibernate");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Write the stopped status: phase `Stopped`, Ready `False` with reason `Stopped`, the last
/// component list kept (like the pause branch).
async fn write_stopped_status(ctx: &Context, lh: &Lakehouse) -> Result<Action, kube::Error> {
    let previous = lh
        .status
        .as_ref()
        .and_then(|status| status.conditions.iter().find(|c| c.type_ == "Ready"));
    let components = lh
        .status
        .as_ref()
        .map(|status| status.components.clone())
        .unwrap_or_default();
    let status = LakehouseStatus {
        phase: "Stopped".into(),
        conditions: vec![ready_condition(
            "Stopped",
            lh.metadata.generation,
            previous,
            &now_rfc3339(),
            None,
        )],
        observed_generation: lh.metadata.generation,
        components,
    };
    patch_lakehouse_status(ctx, lh, status).await?;
    Ok(Action::await_change())
}

async fn reconcile_lakehouse(lh: Arc<Lakehouse>, ctx: Arc<Context>) -> Result<Action, kube::Error> {
    let name = lh.name_any();
    let namespace = lh.namespace().unwrap_or_else(|| "default".into());

    // Deletion first (wave 3a-ii): while the finalizer holds the object, its
    // releases are uninstalled in reverse apply order and no status is written.
    if lh.metadata.deletion_timestamp.is_some() {
        return delete_lakehouse(&lh, &ctx).await;
    }

    if lh.spec.cluster_operation.reconciliation_paused {
        let phase = "Paused";
        let previous = lh
            .status
            .as_ref()
            .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
        let components = lh
            .status
            .as_ref()
            .map(|s| s.components.clone())
            .unwrap_or_default();
        let status = LakehouseStatus {
            phase: phase.into(),
            conditions: vec![ready_condition(
                phase,
                lh.metadata.generation,
                previous,
                &now_rfc3339(),
                None,
            )],
            observed_generation: lh.metadata.generation,
            components,
        };
        patch_lakehouse_status(&ctx, &lh, status).await?;
        tracing::info!(lakehouse = %name, %namespace, "reconciliation paused; nothing was applied");
        return Ok(Action::await_change());
    }

    // v1alpha1 supports exactly one Lakehouse per namespace (decision D18):
    // release names are stable, so a second resource would Helm-upgrade the same
    // releases and apply the same Secret/Cluster names as the first. The oldest
    // resource (creationTimestamp, tie-break by name) owns the namespace; any
    // other one reports Blocked and plans nothing.
    let siblings = Api::<Lakehouse>::namespaced(ctx.client.clone(), &namespace)
        .list(&ListParams::default())
        .await?;
    let oldest = siblings
        .items
        .iter()
        .map(|item| (item.metadata.creation_timestamp.clone(), item.name_any()))
        .min();
    let blocked_by = match oldest {
        Some((_, oldest)) if oldest != name => Some(oldest),
        _ => None,
    };
    if let Some(peer) = blocked_by {
        let message =
            format!("one Lakehouse per namespace in v1alpha1: '{peer}' is older (decision D18)");
        let phase = "Blocked";
        let prev = lh
            .status
            .as_ref()
            .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
        let status = LakehouseStatus {
            phase: phase.into(),
            conditions: vec![ready_condition(
                phase,
                lh.metadata.generation,
                prev,
                &now_rfc3339(),
                None,
            )],
            observed_generation: lh.metadata.generation,
            components: vec![ComponentStatus {
                name: "lakehouse".into(),
                ready: false,
                message: Some(message),
                applied_hash: None,
            }],
        };
        patch_lakehouse_status(&ctx, &lh, status).await?;
        tracing::info!(lakehouse = %name, %namespace, older = %peer, "blocked: one Lakehouse per namespace in v1alpha1");
        return Ok(Action::requeue(Duration::from_secs(30)));
    }

    // From here the resource owns the namespace's releases, so it must not
    // disappear before they are uninstalled (wave 3a-ii). A Blocked resource
    // never applied anything and stays without the finalizer: deleting it must
    // not uninstall the releases of the resource that owns the namespace.
    ensure_lakehouse_finalizer(&ctx, &lh).await?;

    // `stopped` (operator#64) scales the workloads to zero instead of re-applying: the golden
    // values carry `replicas: 1`, so applying would start the pods again and flap them.
    if lh.spec.cluster_operation.stopped {
        return stop_lakehouse(&ctx, &lh, &namespace).await;
    }
    if lh
        .metadata
        .annotations
        .as_ref()
        .is_some_and(|a| a.contains_key(stop::PREVIOUS_REPLICAS))
    {
        restore_lakehouse(&ctx, &lh, &namespace).await?;
        // fall through: the normal reconcile re-applies and reports the real phase
    }

    let plan = plan_lakehouse(&lh.spec);
    // The identity contract decides whether Trino authenticates; its key material decides
    // whether it may start with the HTTPS listener on. A dry run shows the intended state.
    let identity_contract = identity_contract_present(&ctx, &namespace);
    let trino_ready = lh.spec.dry_run
        || !identity_contract
        || trino_key_material_present(&ctx.client, &namespace).await;
    let warehouses_stamp = if identity_contract && trino_ready {
        trino_warehouses_stamp(&ctx.client, &namespace).await
    } else {
        None
    };
    let issuer = if identity_contract {
        identity_issuer(&ctx, &namespace)
    } else {
        None
    };
    let overrides = OverridesContext {
        scope_namespace: Some(&namespace),
        overrides: &lh.spec.component_values,
        profile: lh.spec.profile,
        identity: identity_contract && trino_ready,
        base_domain: None,
        issuer: issuer.as_deref(),
        trino_warehouses: warehouses_stamp.as_deref(),
        streaming: false,
    };
    let previous = lh
        .status
        .as_ref()
        .map(|s| s.components.as_slice())
        .unwrap_or(&[]);
    // Prerequisites first (decision D17): the S3 Secrets and the catalog database.
    // Lakekeeper is installed only once its database is Ready, so `helm --wait`
    // never blocks on a database that does not exist yet.
    let namespace_status = ensure_namespace(&ctx, &namespace, lh.spec.dry_run).await;
    let s3 = ensure_s3_secrets(&ctx, &lh, &namespace).await;
    let database = ensure_catalog_database(&ctx, &lh, &namespace).await;
    let database_ready = database.ready;
    // The permission store's database: the OpenFGA release waits for it, like Lakekeeper.
    let openfga_database = ensure_openfga_database(&ctx, &lh, &namespace).await;
    let openfga_ready = openfga_database.ready;
    // A *new* catalog is applied only once the store's own release serves: the chart's
    // migration Job writes Lakekeeper's authorization model into the store, and `apply_plan`
    // keeps applying after a component failed, so the store's database being Ready is not
    // enough (#1617). A catalog that was Ready before keeps reconciling while the store's
    // *workloads* are down — fail-closed, not uninstalled, and its status stays in the list; a
    // store *database* outage still holds it, and `release_ready` reports why. `previous` is
    // last pass's status, so one bad pass (or a simultaneous store restart) puts the catalog
    // back behind the gate until the store serves again.
    let catalog_was_ready = previous.iter().any(|p| p.name == "lakekeeper" && p.ready);
    let store_up = matches!(
        workloads_ready(&ctx.client, &namespace, "openfga").await,
        Ok((ready, total)) if ready_from_counts(ready, total)
    );
    let permission_store_up = catalog_may_apply(catalog_was_ready, store_up);
    let plan: Vec<ComponentPlan> = plan
        .into_iter()
        .filter(|c| {
            lh.spec.dry_run
                || (release_ready(c.name, database_ready, openfga_ready, trino_ready)
                    && (c.name != "lakekeeper" || permission_store_up))
        })
        .collect();
    let mut outcome = apply_plan(
        &ctx,
        &namespace,
        &plan,
        &overrides,
        lh.spec.dry_run,
        lh.spec.adopt,
        previous,
    )
    .await;
    outcome.components.push(namespace_status);
    if !lh.spec.dry_run && !(database_ready && openfga_ready && permission_store_up) {
        let message = if !database_ready {
            "waiting for the catalog database"
        } else if !openfga_ready {
            "waiting for the permission store's database"
        } else {
            "waiting for the permission store's workloads"
        };
        outcome.components.push(ComponentStatus {
            name: "lakekeeper".into(),
            ready: false,
            message: Some(message.into()),
            applied_hash: None,
        });
    }
    if !lh.spec.dry_run && !openfga_ready {
        outcome.components.push(ComponentStatus {
            name: "openfga".into(),
            ready: false,
            message: Some("waiting for the permission store's database".into()),
            applied_hash: None,
        });
    }
    if identity_contract && !trino_ready && !lh.spec.dry_run {
        outcome.components.push(ComponentStatus {
            name: "trino".into(),
            ready: false,
            message: Some(
                "waiting for the Trino key material (trino-coordinator-tls, \
                 trino-internal-secret, trino-password-db, sp-catalog-trino)"
                    .into(),
            ),
            applied_hash: None,
        });
    }
    // The bootstrap Job needs the charts it talks to.
    let ready = |name: &str| outcome.components.iter().any(|c| c.name == name && c.ready);
    let charts_ready = ready("lakekeeper")
        && (lh.spec.storage.implementation != StorageImpl::Seaweedfs || ready("seaweedfs"));
    let bootstrap = if charts_ready || lh.spec.dry_run {
        ensure_bootstrap(&ctx, &lh, &namespace, previous).await
    } else {
        ComponentStatus {
            name: "lakekeeper-bootstrap".into(),
            ready: false,
            message: Some("waiting for Lakekeeper and SeaweedFS".into()),
            applied_hash: None,
        }
    };
    // The versioned bucket Nova publishes notebooks to needs the object store, not the catalog.
    let notebooks_bucket = if charts_ready || lh.spec.dry_run {
        ensure_notebooks_bucket(&ctx, &lh, &namespace, previous).await
    } else {
        None
    };
    // The bucket of the volumes gateway (#92): the files of every Volume.
    let volumes_bucket = if charts_ready || lh.spec.dry_run {
        ensure_volumes_bucket(&ctx, &lh, &namespace, previous).await
    } else {
        None
    };
    // The object-store archive: the destination bucket, then the nightly sync into it.
    let archive = if charts_ready || lh.spec.dry_run {
        ensure_archive(&ctx, &lh, &namespace, previous).await
    } else {
        None
    };
    // The ingress policy comes after the bootstrap: the bootstrap pod is one of its peers, and
    // the policy also applies to pods that are already running. Once the bootstrap has run, the
    // policy can only keep callers out, never the bootstrap itself.
    let network_policy = if bootstrap.ready || lh.spec.dry_run {
        ensure_lakekeeper_network_policy(&ctx, &lh, &namespace).await
    } else {
        None
    };
    // The permission store's policy: it has no authentication of its own, and the catalog is
    // its only caller.
    let openfga_policy = ensure_openfga_network_policy(&ctx, &lh, &namespace).await;
    // The two CNPG Postgres clusters' ingress policies (stardelt/stardelt#4147): only the
    // CNPG operator, Prometheus, same-cluster peers and the owning service reach 5432/8000/9187.
    let lakekeeper_pg_policy = ensure_lakekeeper_pg_network_policy(&ctx, &lh, &namespace).await;
    let openfga_pg_policy = ensure_openfga_pg_network_policy(&ctx, &lh, &namespace).await;
    // The object store's unsigned ports: only SeaweedFS's own pods may reach them.
    let seaweedfs_policy = ensure_seaweedfs_network_policy(&ctx, &lh, &namespace).await;
    // The S3 gateway's ingress gate (stardelt/stardelt#4148): only admitted callers reach 8333.
    let seaweedfs_s3_policy = ensure_seaweedfs_s3_network_policy(&ctx, &lh, &namespace).await;
    // Egress from scheduled notebook pods: user code reaches the engine and the S3 gateway,
    // nothing private (stardelt-platform#1100).
    let notebook_egress = ensure_pipeline_notebook_egress(&ctx, &lh, &namespace).await;
    let notebook_public_egress = ensure_notebook_public_egress(&ctx, &lh, &namespace).await;
    // The compute endpoint: after the S3 Secret it reads, before discovery advertises the catalog.
    let spark = ensure_spark(&ctx, &lh, &namespace).await;
    // The discovery ConfigMap is published last: it advertises a working catalog.
    let discovery = ensure_discovery(
        &ctx,
        &lh,
        &namespace,
        bootstrap.ready,
        identity_contract && trino_ready,
    )
    .await;
    let mut components = vec![s3, openfga_database, database];
    components.append(&mut outcome.components);
    components.extend(notebooks_bucket);
    components.extend(volumes_bucket);
    components.extend(archive);
    components.extend(network_policy);
    components.extend(openfga_policy);
    components.extend(lakekeeper_pg_policy);
    components.extend(openfga_pg_policy);
    components.extend(seaweedfs_policy);
    components.extend(seaweedfs_s3_policy);
    components.extend(notebook_egress);
    components.extend(notebook_public_egress);
    components.push(bootstrap);
    components.extend(spark);
    // The engine has loaded every SqlWarehouse (po263c): `Ready` means a member can query.
    if !lh.spec.dry_run && identity_contract && trino_ready {
        components.extend(crate::warehouses_ready::status(&ctx.client, &namespace, &name).await);
    }
    components.push(discovery);
    outcome.components = components;
    let phase = phase(lh.spec.dry_run, &outcome);
    // Check back quickly while the install is still converging.
    let requeue = if outcome.components.iter().all(|c| c.ready) {
        300
    } else {
        30
    };

    let prev = lh
        .status
        .as_ref()
        .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
    let now = now_rfc3339();
    let mut conditions = vec![ready_condition(
        phase,
        lh.metadata.generation,
        prev,
        &now,
        waiting_message(&outcome),
    )];
    if let Some(storage) = storage_plug_condition(
        &lh.spec,
        lh.status
            .as_ref()
            .map(|s| s.conditions.as_slice())
            .unwrap_or(&[]),
        lh.metadata.generation,
        &now,
    ) {
        conditions.push(storage);
    }
    let status = LakehouseStatus {
        phase: phase.into(),
        conditions,
        observed_generation: lh.metadata.generation,
        components: outcome.components,
    };
    patch_lakehouse_status(&ctx, &lh, status).await?;
    tracing::info!(lakehouse = %name, phase, dry_run = lh.spec.dry_run, "reconciled");
    Ok(Action::requeue(Duration::from_secs(requeue)))
}

/// The application databases that hibernate with a stopped `PlatformInstance`.
const PLATFORM_APPLICATION_CLUSTERS: [&str; 4] = [
    "keycloak-pg",
    NOVA_CLUSTER,
    SUPERSET_CLUSTER,
    AIRFLOW_CLUSTER,
];

/// The CronJobs that read the application databases: suspended while a `PlatformInstance` is
/// stopped and unsuspended when it is restored. The access-sync and maintenance Jobs are not
/// in this list and keep running.
const PLATFORM_STOP_CRONJOBS: [&str; 4] = [
    crate::pg_dump::SUPERSET_JOB,
    crate::pg_dump::AIRFLOW_JOB,
    crate::superset::GROUP_ROLES_JOB,
    crate::airflow::GROUP_ROLES_JOB,
];

/// Stop a `PlatformInstance` (operator#64): scale every workload the platform releases rendered
/// to zero, hibernate the four application databases, suspend the four CronJobs that read them
/// and report `Stopped`. The replica counts are recorded in [`stop::PREVIOUS_REPLICAS`] the
/// first time, so an unstop restores them and unsuspends the CronJobs.
///
/// The CNPG operator's own release is never stopped: it processes `cnpg.io/hibernation` on the
/// four application clusters (`keycloak-pg`, `nova-pg`, `superset-pg`, `airflow-pg`) and is not
/// in the data path, so it stays at one. The access-sync and maintenance CronJobs keep running.
async fn stop_platform(
    ctx: &Context,
    instance: &PlatformInstance,
    namespace: &str,
) -> Result<Action, kube::Error> {
    let name = instance.name_any();
    let resource = resource_name("PlatformInstance", &name);
    let plan: Vec<ComponentPlan> = plan_platform(&instance.spec)
        .into_iter()
        .chain(plan_pillars(&instance.spec))
        .filter(|component| component.name != "cnpg")
        .collect();
    let annotation = instance
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(stop::PREVIOUS_REPLICAS));
    let (workloads, fresh) = stop_workloads(
        ctx,
        &plan,
        namespace,
        annotation.map(String::as_str),
        &resource,
    )
    .await?;
    if fresh && workloads.is_empty() {
        tracing::info!(
            instance = %name,
            %namespace,
            "stopped; no workload was ever applied, so nothing was scaled"
        );
        return write_stopped_platform_status(ctx, instance).await;
    }
    if fresh {
        let mut annotations = serde_json::Map::new();
        annotations.insert(
            stop::PREVIOUS_REPLICAS.to_string(),
            json!(stop::annotation_value(&workloads)),
        );
        Api::<PlatformInstance>::all(ctx.client.clone())
            .patch(
                &name,
                &PatchParams::default(),
                &Patch::Merge(json!({ "metadata": { "annotations": annotations } })),
            )
            .await?;
    }
    for (kind, workload, _) in &workloads {
        scale_workload(ctx, namespace, kind, workload, 0).await?;
    }
    set_hibernation(ctx, namespace, &PLATFORM_APPLICATION_CLUSTERS, true).await?;
    set_platform_cronjobs_suspended(ctx, namespace, true).await?;
    write_stopped_platform_status(ctx, instance).await
}

/// Undo a stop: restore the recorded replica counts, unsuspend the database CronJobs, lift the
/// hibernation annotation and drop the record. The caller falls through to the normal reconcile,
/// which re-applies the releases and reports the real phase.
async fn restore_platform(
    ctx: &Context,
    instance: &PlatformInstance,
    namespace: &str,
) -> Result<(), kube::Error> {
    let name = instance.name_any();
    let annotation = instance
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(stop::PREVIOUS_REPLICAS))
        .cloned()
        .unwrap_or_default();
    restore_workloads(
        ctx,
        namespace,
        &PLATFORM_APPLICATION_CLUSTERS,
        &annotation,
        &resource_name("PlatformInstance", &name),
    )
    .await?;
    set_platform_cronjobs_suspended(ctx, namespace, false).await?;
    let mut annotations = serde_json::Map::new();
    annotations.insert(stop::PREVIOUS_REPLICAS.to_string(), serde_json::Value::Null);
    Api::<PlatformInstance>::all(ctx.client.clone())
        .patch(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "metadata": { "annotations": annotations } })),
        )
        .await?;
    Ok(())
}

/// Write the stopped status of a `PlatformInstance`: phase `Stopped`, Ready `False` with reason
/// `Stopped`, the last component list kept (like the pause branch).
async fn write_stopped_platform_status(
    ctx: &Context,
    instance: &PlatformInstance,
) -> Result<Action, kube::Error> {
    let name = instance.name_any();
    let previous = instance
        .status
        .as_ref()
        .and_then(|status| status.conditions.iter().find(|c| c.type_ == "Ready"));
    let components = instance
        .status
        .as_ref()
        .map(|status| status.components.clone())
        .unwrap_or_default();
    let status = PlatformInstanceStatus {
        phase: "Stopped".into(),
        conditions: vec![ready_condition(
            "Stopped",
            instance.metadata.generation,
            previous,
            &now_rfc3339(),
            None,
        )],
        observed_generation: instance.metadata.generation,
        components,
    };
    Api::<PlatformInstance>::all(ctx.client.clone())
        .patch_status(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": status })),
        )
        .await?;
    crate::metrics::record_status_write("platform");
    Ok(Action::await_change())
}

async fn reconcile_platform(
    instance: Arc<PlatformInstance>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    let name = instance.name_any();
    // Deletion first (D18, epic#55 DoD 3): while the finalizer holds the object, its releases
    // are uninstalled in reverse apply order and no status is written.
    if instance.metadata.deletion_timestamp.is_some() {
        return delete_platform(&instance, &ctx).await;
    }
    // From here the resource owns the releases, so it must not disappear before they are
    // uninstalled. A paused instance may have applied them; a dry-run one never did, and its
    // delete branch above removes the finalizer without a Helm call.
    ensure_platform_finalizer(&ctx, &instance).await?;

    // The bare workloads carry this reference, so the garbage collector removes them with
    // the instance (D18). Secrets, PVCs and the CNPG Clusters never get it.
    let owner = platform_owner(&instance);
    if instance.spec.cluster_operation.reconciliation_paused {
        let phase = "Paused";
        let prev = instance
            .status
            .as_ref()
            .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
        let components = instance
            .status
            .as_ref()
            .map(|s| s.components.clone())
            .unwrap_or_default();
        let status = PlatformInstanceStatus {
            phase: phase.into(),
            conditions: vec![ready_condition(
                phase,
                instance.metadata.generation,
                prev,
                &now_rfc3339(),
                None,
            )],
            observed_generation: instance.metadata.generation,
            components,
        };
        let api: Api<PlatformInstance> = Api::all(ctx.client.clone());
        api.patch_status(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": status })),
        )
        .await?;
        crate::metrics::record_status_write("platform");
        tracing::info!(instance = %name, "reconciliation paused; nothing was applied");
        return Ok(Action::await_change());
    }

    // `stopped` (operator#64) scales the platform install's workloads to zero instead of
    // re-applying it: the golden values carry `replicas: 1`, so applying would start the pods
    // again and flap them. The CNPG operator's release is never part of it (see stop_platform).
    let namespace = instance.spec.namespace.clone();
    if instance.spec.cluster_operation.stopped {
        return stop_platform(&ctx, &instance, &namespace).await;
    }
    if instance
        .metadata
        .annotations
        .as_ref()
        .is_some_and(|a| a.contains_key(stop::PREVIOUS_REPLICAS))
    {
        restore_platform(&ctx, &instance, &namespace).await?;
        // fall through: the normal reconcile re-applies and reports the real phase
    }

    let plan = plan_platform(&instance.spec);
    let pillar_plan = plan_pillars(&instance.spec);
    let issuer = crate::identity::issuer_url(&instance.spec).ok().flatten();
    let overrides = OverridesContext {
        // PlatformInstance is cluster-scoped: valuesFrom refs must name their
        // namespace explicitly.
        scope_namespace: None,
        overrides: &instance.spec.component_values,
        profile: instance.spec.profile,
        identity: instance.spec.identity.mode != IdentityMode::None,
        base_domain: instance.spec.base_domain.as_deref(),
        issuer: issuer.as_deref(),
        trino_warehouses: None,
        streaming: instance.spec.pillars.streaming,
    };
    let previous = instance
        .status
        .as_ref()
        .map(|s| s.components.as_slice())
        .unwrap_or(&[]);
    // Airflow's Secrets come before its release: its pods read them when they start.
    let namespace_status = ensure_namespace(&ctx, &namespace, instance.spec.dry_run).await;
    let airflow_secrets = ensure_airflow_secrets(&ctx, &instance.spec).await;
    // Superset's Secrets come before its release.
    let superset_secrets = ensure_superset_secrets(&ctx, &instance.spec).await;
    let superset_rbac = ensure_superset_rbac(&ctx, &instance.spec, &owner).await;
    // The store's seal key comes before its release: the pod mounts Secret openbao-seal-key and the
    // static seal is what lets it unseal itself after a restart.
    let openbao_seal = ensure_openbao_seal_key(&ctx, &instance.spec).await;
    // The secrets contract (decision D23): published before the plan is applied so a Connection
    // reconciled in the same tick already sees which store to sync from.
    let secrets_mode = ensure_secrets_mode(&ctx, &instance.spec).await;
    let mut outcome = apply_plan(
        &ctx,
        &instance.spec.namespace,
        &plan,
        &overrides,
        instance.spec.dry_run,
        false,
        previous,
    )
    .await;
    outcome.components.push(namespace_status);
    if let Some(contract) = secrets_mode {
        outcome.components.push(contract);
    }
    if let Some(store) = ensure_external_store(&ctx, &instance.spec).await {
        outcome.components.push(store);
    }
    if let Some(stores) = ensure_external_group_stores(&ctx, &instance.spec).await {
        outcome.components.push(stores);
    }
    if let Some(seal) = openbao_seal {
        outcome.components.push(seal);
    }
    // The store is initialised after its release answered: the recovery key and the initial root
    // token live in Secret openbao-init (sandbox only), which the KV mount, the JWT role and the
    // per-group stores read.
    if let Some(init) = ensure_openbao_init(&ctx, &instance.spec).await {
        outcome.components.push(init);
    }
    if let Some(stores) = ensure_group_stores(&ctx, &instance.spec).await {
        outcome.components.push(stores);
    }
    if let Some(secrets) = airflow_secrets {
        outcome.components.push(secrets);
    }
    if let Some(secrets) = superset_secrets {
        outcome.components.push(secrets);
    }
    if let Some(rbac) = superset_rbac {
        // Applied before the release (the pods run as its ServiceAccount); reported with the other Superset steps.
        outcome.components.push(rbac);
    }
    if let Some(rbac) = ensure_airflow_rbac(&ctx, &instance.spec, &owner).await {
        outcome.components.push(rbac);
    }
    // The backup stores precede any Cluster that names one (platform#1234); the plugin release
    // is in the plan applied above, so its CRD exists by now.
    outcome
        .components
        .push(ensure_barman_cloud(&ctx, &instance.spec).await);
    // The Superset and Airflow metadata databases (platform#3275 slice a): their pillars apply
    // the chart releases that read them, and both Clusters name their ObjectStore above.
    if let Some(database) = ensure_superset_pg(&ctx, &instance.spec).await {
        outcome.components.push(database);
    }
    if let Some(database) = ensure_airflow_pg(&ctx, &instance.spec).await {
        outcome.components.push(database);
    }
    // The identity database comes before the contract that points the components at it.
    if let Some(database) = ensure_keycloak_pg(&ctx, &instance.spec).await {
        outcome.components.push(database);
    }
    // The credentials the realm import resolves come next: the workload below mounts them, and
    // the database is not needed for them.
    if let Some(secrets) = ensure_identity_secrets(&ctx, &instance.spec).await {
        outcome.components.push(secrets);
    }
    // The workload that serves the realm comes next: it reads the database and the
    // identity Secrets, and the contract below advertises its issuer.
    if let Some(keycloak) = ensure_keycloak(&ctx, &instance.spec, &owner).await {
        outcome.components.push(keycloak);
    }
    // The identity contract is published after the components it points the others to.
    if let Some(identity) = ensure_identity(&ctx, &instance.spec, &owner).await {
        outcome.components.push(identity);
    }
    // The catalog's own client: created before the Lakehouse bootstrap can ask for it.
    if let Some(principals) = ensure_catalog_principals(&ctx, &instance.spec).await {
        outcome.components.push(principals);
    }
    // The catalog loop: the two ConfigMaps it writes first, then the CronJob that needs them.
    if let Some(config_maps) = ensure_trino_config_maps(&ctx, &instance.spec).await {
        outcome.components.push(config_maps);
    }
    if let Some(tls) = ensure_trino_tls(&ctx, &instance.spec).await {
        outcome.components.push(tls);
    }
    if let Some(auth) = ensure_trino_auth_secrets(&ctx, &instance.spec).await {
        outcome.components.push(auth);
    }
    if let Some(sync) = ensure_access_sync(&ctx, &instance.spec, &owner).await {
        outcome.components.push(sync);
    }
    // Nova comes last: its database and its session key first, then the workload that reads
    // them, the object-store keys of the Lakehouse and the identity contract above.
    if let Some(database) = ensure_nova_pg(&ctx, &instance.spec).await {
        outcome.components.push(database);
    }
    if let Some(session) = ensure_nova_session(&ctx, &instance.spec).await {
        outcome.components.push(session);
    }
    if let Some(events) = ensure_nova_events(&ctx, &instance.spec).await {
        outcome.components.push(events);
    }
    if let Some(nova) = ensure_nova(&ctx, &instance.spec, &owner).await {
        outcome.components.push(nova);
    }
    // The optional pillars come after the core (#1735): their charts run with
    // `helm --wait --timeout 10m`, so a failing hook in one of them must not hold sign-in and
    // Nova. Their own steps follow the releases they need.
    if let Some(job) = ensure_airflow_group_roles(&ctx, &instance.spec, &owner).await {
        outcome.components.push(job);
    }
    if let Some(dumps) = ensure_pg_dumps(&ctx, &instance.spec, &owner).await {
        outcome.components.push(dumps);
    }
    if let Some(job) = ensure_superset_group_roles(&ctx, &instance.spec, &owner).await {
        outcome.components.push(job);
    }
    // Superset's ingress policies gate the web and Redis ports (stardelt/stardelt#4130).
    if let Some(policy) =
        ensure_superset_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // Airflow's ingress policies gate its API server, statsd and triggerer ports
    // (stardelt/stardelt#4146).
    if let Some(policy) =
        ensure_airflow_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // The CNPG Postgres clusters' ingress policies gate 5432, 8000 and 9187
    // (stardelt/stardelt#4147).
    if let Some(policy) =
        ensure_keycloak_pg_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    if let Some(policy) =
        ensure_nova_pg_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    if let Some(policy) =
        ensure_superset_pg_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    if let Some(policy) =
        ensure_airflow_pg_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // OpenBao's ingress policy gates the sandbox store's API and cluster ports
    // (stardelt/stardelt#4146).
    if let Some(policy) =
        ensure_openbao_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // The control plane's ingress policies gate the operator pods' webhook and metrics
    // ports (stardelt/stardelt#4207, slice 6 of #3098).
    if let Some(policy) =
        ensure_control_plane_network_policies(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // The Trino ingress policies gate the query engine's ports; apply them before the
    // lakehouse release starts its pods (stardelt/stardelt#4129).
    if let Some(policy) =
        ensure_trino_network_policy(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    // The namespace-wide default deny comes last, after every allow policy above, so a
    // fresh namespace never runs with the deny before the allows (stardelt/stardelt#4208).
    if let Some(policy) =
        ensure_default_deny_ingress(&ctx, &instance.spec, &instance.spec.namespace).await
    {
        outcome.components.push(policy);
    }
    let mut pillar_outcome = apply_plan(
        &ctx,
        &instance.spec.namespace,
        &pillar_plan,
        &overrides,
        instance.spec.dry_run,
        false,
        previous,
    )
    .await;
    if let Some(bus) = ensure_kafka_broker(&ctx, &instance.spec).await {
        pillar_outcome.components.push(bus);
    }
    // `Ready` is the core's (#1735): a failing optional pillar is the `PillarsReady` condition.
    // The ingress and monitoring steps are core, so their rows must be in `outcome` before
    // `platform_status` reads the phase (#1787).
    let pillar_components = pillar_outcome.components.clone();
    // The Ingress objects come last: they route to the Services above.
    if let Some(ingress) = ensure_ingress(&ctx, &instance.spec, &owner).await {
        outcome.components.push(ingress);
    }
    // The customer's Prometheus (operator#607): ServiceMonitors for the components that expose
    // metrics, gated on the CRDs — an apply without them would fail the whole reconcile.
    let monitoring_crds = crate::monitoring::crds_present(&ctx.client).await;
    if let Some(monitoring) =
        crate::monitoring::ensure(&ctx, &instance, &owner, monitoring_crds).await
    {
        outcome.components.push(monitoring);
    }
    let status = platform_status(
        &instance,
        &outcome,
        monitoring_crds,
        &pillar_components,
        &now_rfc3339(),
    );
    let phase = status.phase.clone();
    let api: Api<PlatformInstance> = Api::all(ctx.client.clone());
    api.patch_status(
        &name,
        &PatchParams::default(),
        &Patch::Merge(json!({ "status": status })),
    )
    .await?;
    crate::metrics::record_status_write("platform");
    tracing::info!(instance = %name, phase, dry_run = instance.spec.dry_run, "reconciled");
    Ok(Action::requeue(Duration::from_secs(300)))
}

/// Assemble a reconciled `PlatformInstance`'s status (#1787).
///
/// `core` holds every component the core applied — the `ingress` and `monitoring` rows included —
/// so `phase`/`waiting_message` see a failing one. The optional pillars are `PillarsReady` alone
/// (#1735): they are appended to `status.components` but never hold `Ready`.
fn platform_status(
    instance: &PlatformInstance,
    core: &PlanOutcome,
    monitoring_crds: bool,
    pillars: &[ComponentStatus],
    now: &str,
) -> PlatformInstanceStatus {
    let phase = phase(instance.spec.dry_run, core);
    let mut components = core.components.clone();
    components.extend(pillars.iter().cloned());
    let prev = instance
        .status
        .as_ref()
        .and_then(|s| s.conditions.iter().find(|c| c.type_ == "Ready"));
    let mut conditions = vec![ready_condition(
        phase,
        instance.metadata.generation,
        prev,
        now,
        waiting_message(core),
    )];
    if let Some(message) = instance.spec.profile.deprecated_message() {
        conditions.push(crate::conditions::set_condition(
            instance
                .status
                .as_ref()
                .map(|s| s.conditions.as_slice())
                .unwrap_or(&[]),
            "ProfileDeprecated",
            "True",
            "DeprecatedName",
            Some(message.to_string()),
            instance.metadata.generation,
            now,
        ));
    }
    conditions.extend(plugs_conditions(
        &instance.spec,
        instance
            .status
            .as_ref()
            .map(|s| s.conditions.as_slice())
            .unwrap_or(&[]),
        instance.metadata.generation,
        now,
    ));
    let previous_monitoring = instance.status.as_ref().and_then(|s| {
        s.conditions
            .iter()
            .find(|c| c.type_ == "MonitoringCRDsMissing")
    });
    if let Some(condition) = crate::monitoring::condition(
        instance.spec.monitoring.enabled,
        monitoring_crds,
        instance.metadata.generation,
        previous_monitoring,
        now,
    ) {
        conditions.push(condition);
    }
    let previous_allow_list = instance.status.as_ref().and_then(|s| {
        s.conditions
            .iter()
            .find(|c| c.type_ == "AllowListNotEnforced")
    });
    if let Some(condition) = crate::ingress::allow_list_condition(
        &instance.spec,
        instance.metadata.generation,
        previous_allow_list,
        now,
    ) {
        conditions.push(condition);
    }
    let previous_pillars = instance
        .status
        .as_ref()
        .and_then(|s| s.conditions.iter().find(|c| c.type_ == "PillarsReady"));
    if let Some(condition) =
        pillars_condition(pillars, previous_pillars, instance.metadata.generation, now)
    {
        conditions.push(condition);
    }
    PlatformInstanceStatus {
        phase: phase.into(),
        conditions,
        observed_generation: instance.metadata.generation,
        components,
    }
}

pub(crate) fn error_policy<K>(_obj: Arc<K>, err: &kube::Error, _ctx: Arc<Context>) -> Action {
    crate::metrics::record_reconcile_error();
    tracing::warn!(error = %err, "reconcile failed");
    Action::requeue(Duration::from_secs(30))
}

#[cfg(test)]
#[path = "controller_tests.rs"]
mod tests;
