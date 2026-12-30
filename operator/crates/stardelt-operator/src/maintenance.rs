//! The per-`Catalog` maintenance CronJob (operator#476, slice b): one Job at
//! `spec.maintenance.schedule` that runs `stardelt maintenance run --catalog <name>` as the
//! team's pipeline principal. Pure builders; the `Catalog` controller that applies them and
//! writes `MaintenanceReady` is slice b2.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::batch::v1::{CronJob, CronJobSpec, Job, JobSpec, JobTemplateSpec};
use k8s_openapi::api::core::v1::{
    Capabilities, ConfigMap, Container, EnvVar, EnvVarSource, LocalObjectReference, Pod,
    PodSecurityContext, PodSpec, PodTemplateSpec, ResourceRequirements, SeccompProfile,
    SecretKeySelector, SecretVolumeSource, SecurityContext, Volume, VolumeMount,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::OwnerReference;
use kube::ResourceExt;
use kube::api::{Api, ListParams, LogParams, ObjectMeta};
use kube::runtime::controller::Action;

use crate::conditions::{merge_condition, set_condition};
use crate::controller::{Context, delete_ignoring_not_found, now_rfc3339};
use crate::crd::{
    Catalog, CatalogDomainStatus, CatalogSource, MaintenanceSpec, MaintenanceStatus,
    ServicePrincipal, principal_client_id,
};
use crate::identity::PLATFORM_REALM;
use crate::objects::FIELD_MANAGER;

/// Prefix of the CronJob name; the catalog name follows (`maint-<catalog>`).
pub const JOB_PREFIX: &str = "maint-";
/// The CLI image, pinned by digest under the immutable release tag `v0.0.4`: the digest is
/// what runs, and the tag is what `scripts/check-cli-image.sh` compares against the registry.
///
/// This is the build of `stardelt/stardelt` `15dff221646fab7ae8c82c1d39c01ca781a3fad0`
/// (release `v0.0.4`), which also names
/// its commit in `org.opencontainers.image.revision`: `_fetch_token` posts with
/// `verify=certifi.where()`, so the identity endpoint's public certificate verifies while the
/// Trino connection keeps `REQUESTS_CA_BUNDLE` (operator#653). A new release moves `IMAGE` and
/// nothing else does.
pub const IMAGE: &str = "ghcr.io/stardelt/stardelt-cli:v0.0.4@sha256:47e12f49fdf810042fdc74d77a813a186941861c3e00ea4faa97c792c98fb81e";

/// Environment variable that overrides the embedded CLI image at runtime.
pub const IMAGE_OVERRIDE_ENV: &str = "STARDELT_OVERRIDE_CLI_IMAGE";

/// Repository every CLI image override must belong to.
pub const IMAGE_REPOSITORY: &str = "ghcr.io/stardelt/stardelt-cli";

/// The CLI image the maintenance Job runs: [`IMAGE`] unless `STARDELT_OVERRIDE_CLI_IMAGE`
/// names a digest-pinned override of the CLI repository.
pub fn image() -> String {
    image_with(|name| std::env::var(name).ok())
}

/// [`image`] with an injected environment lookup, so tests can exercise the wiring
/// without mutating the process environment.
pub fn image_with<F>(lookup: F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    crate::provision::image_override_with(IMAGE_OVERRIDE_ENV, IMAGE, IMAGE_REPOSITORY, lookup)
}

pub fn job_name(catalog: &str) -> String {
    format!("{JOB_PREFIX}{catalog}")
}

/// The policy as the JSON the CLI reads from `STARDELT_MAINTENANCE_POLICY`. `MaintenanceSpec`
/// serializes to the camelCase keys `maintenance.py::_settings` expects.
pub fn policy_json(spec: &MaintenanceSpec) -> String {
    serde_json::to_string(spec).expect("MaintenanceSpec is a plain struct and always serializes")
}

/// The client-credentials token endpoint: the platform realm in the platform's own Keycloak,
/// or the external issuer's token endpoint when the platform runs against an external IdP
/// (`PlatformInstance.spec.identity.issuerUrl`).
pub fn token_url(issuer_url: Option<&str>) -> String {
    match issuer_url {
        Some(issuer) => format!(
            "{}/protocol/openid-connect/token",
            issuer.trim_end_matches('/')
        ),
        None => {
            format!("http://keycloak:8080/realms/{PLATFORM_REALM}/protocol/openid-connect/token")
        }
    }
}

/// The minute a catalog's maintenance starts when it keeps the default schedule
/// (operator#490): nine catalogs on one node used to start in the same second.
///
/// FNV-1a over the name in `1..=49`, so minute 0 stays free for an explicit schedule and
/// the value is stable across releases (unlike `DefaultHasher`, which is not guaranteed
/// to keep its algorithm).
pub fn stagger_minute(catalog: &str) -> u32 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in catalog.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    1 + (hash % 49) as u32
}

/// The schedule the CronJob actually carries: the catalog's own when it set one, the
/// name-staggered default otherwise.
pub fn effective_schedule(catalog: &str, spec: &MaintenanceSpec) -> String {
    if spec.schedule == MaintenanceSpec::DEFAULT_SCHEDULE {
        format!("{} 2 * * *", stagger_minute(catalog))
    } else {
        spec.schedule.clone()
    }
}

fn labels(catalog: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "app.kubernetes.io/managed-by".to_string(),
            FIELD_MANAGER.to_string(),
        ),
        ("stardelt.io/catalog".to_string(), catalog.to_string()),
    ])
}

/// The CronJob a `Catalog` becomes. Pure: no client, no cluster state.
pub fn cron_job(
    namespace: &str,
    catalog: &str,
    owner_group: &str,
    spec: &MaintenanceSpec,
    token_url: &str,
    owner: &OwnerReference,
    image: &str,
) -> CronJob {
    let principal = format!("pipeline-{owner_group}");
    let secret = format!("sp-{principal}");
    let job_labels = labels(catalog);

    let container = Container {
        name: "maintenance".to_string(),
        image: Some(image.to_string()),
        command: Some(vec![
            "stardelt".to_string(),
            "maintenance".to_string(),
            "run".to_string(),
            "--catalog".to_string(),
            catalog.to_string(),
        ]),
        env: Some(vec![
            EnvVar {
                name: "STARDELT_MAINTENANCE_POLICY".into(),
                value: Some(policy_json(spec)),
                ..EnvVar::default()
            },
            EnvVar {
                name: "TRINO_URL".into(),
                value_from: Some(EnvVarSource {
                    config_map_key_ref: Some(k8s_openapi::api::core::v1::ConfigMapKeySelector {
                        name: "stardelt-identity".into(),
                        key: "trinoUrl".into(),
                        optional: Some(true),
                    }),
                    ..EnvVarSource::default()
                }),
                ..EnvVar::default()
            },
            EnvVar {
                name: "PIPELINE_TOKEN_URL".into(),
                value: Some(token_url.to_string()),
                ..EnvVar::default()
            },
            EnvVar {
                name: "PIPELINE_CLIENT_ID".into(),
                value: Some(principal_client_id(&principal)),
                ..EnvVar::default()
            },
            EnvVar {
                name: "PIPELINE_CLIENT_SECRET".into(),
                value_from: Some(EnvVarSource {
                    secret_key_ref: Some(SecretKeySelector {
                        name: secret,
                        key: "client-secret".into(),
                        optional: Some(false),
                    }),
                    ..EnvVarSource::default()
                }),
                ..EnvVar::default()
            },
            EnvVar {
                name: "REQUESTS_CA_BUNDLE".into(),
                value: Some("/etc/stardelt/trino-ca/ca.crt".into()),
                ..EnvVar::default()
            },
        ]),
        resources: Some(ResourceRequirements {
            requests: Some(BTreeMap::from([
                ("cpu".to_string(), Quantity("50m".to_string())),
                ("memory".to_string(), Quantity("128Mi".to_string())),
            ])),
            limits: Some(BTreeMap::from([
                ("cpu".to_string(), Quantity("500m".to_string())),
                ("memory".to_string(), Quantity("512Mi".to_string())),
            ])),
            ..ResourceRequirements::default()
        }),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".to_string()]),
                ..Capabilities::default()
            }),
            seccomp_profile: Some(SeccompProfile {
                type_: "RuntimeDefault".to_string(),
                ..SeccompProfile::default()
            }),
            ..SecurityContext::default()
        }),
        volume_mounts: Some(vec![VolumeMount {
            name: "trino-ca".to_string(),
            mount_path: "/etc/stardelt/trino-ca".to_string(),
            read_only: Some(true),
            ..VolumeMount::default()
        }]),
        ..Container::default()
    };

    let pod_spec = PodSpec {
        restart_policy: Some("Never".to_string()),
        image_pull_secrets: Some(vec![LocalObjectReference {
            name: "ghcr-creds".to_string(),
        }]),
        // Pod Security `restricted` (platform#1096 question 5): the CLI image already
        // runs as UID 65532 (stardelt-python/image/Dockerfile), so this asserts what is
        // true and lets a kubelet on a `restricted` namespace start the pod. The
        // container-level fields (allowPrivilegeEscalation, capabilities, seccomp) are
        // set above and stay where they are.
        security_context: Some(PodSecurityContext {
            run_as_non_root: Some(true),
            ..PodSecurityContext::default()
        }),
        containers: vec![container],
        volumes: Some(vec![Volume {
            name: "trino-ca".to_string(),
            secret: Some(SecretVolumeSource {
                secret_name: Some("trino-ca".to_string()),
                optional: Some(true),
                items: Some(vec![k8s_openapi::api::core::v1::KeyToPath {
                    key: "tls.crt".to_string(),
                    path: "ca.crt".to_string(),
                    mode: None,
                    ..k8s_openapi::api::core::v1::KeyToPath::default()
                }]),
                ..SecretVolumeSource::default()
            }),
            ..Volume::default()
        }]),
        ..PodSpec::default()
    };

    CronJob {
        metadata: ObjectMeta {
            name: Some(job_name(catalog)),
            namespace: Some(namespace.to_string()),
            labels: Some(job_labels.clone()),
            owner_references: Some(vec![owner.clone()]),
            ..ObjectMeta::default()
        },
        spec: CronJobSpec {
            schedule: effective_schedule(catalog, spec),
            concurrency_policy: Some("Forbid".to_string()),
            successful_jobs_history_limit: Some(1),
            failed_jobs_history_limit: Some(1),
            job_template: JobTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(job_labels.clone()),
                    ..ObjectMeta::default()
                }),
                spec: Some(JobSpec {
                    backoff_limit: Some(0),
                    // One hour is long enough for a small catalog and short enough that a
                    // wedged job does not hold `Forbid` until the next schedule.
                    active_deadline_seconds: Some(3600),
                    template: PodTemplateSpec {
                        metadata: Some(ObjectMeta {
                            labels: Some(job_labels),
                            ..ObjectMeta::default()
                        }),
                        spec: Some(pod_spec),
                    },
                    ..JobSpec::default()
                }),
            },
            ..CronJobSpec::default()
        },
        ..CronJob::default()
    }
}

/// The summary line `stardelt maintenance run` writes last:
/// `{"catalog": …, "tablesDone": n, "tablesFailed": m}`. It is the last such line, not the last
/// line: a warning after it must not hide the result.
pub fn parse_summary(log: &str) -> Option<(i64, i64)> {
    log.lines().rev().find_map(|line| {
        let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
        Some((
            value.get("tablesDone")?.as_i64()?,
            value.get("tablesFailed")?.as_i64()?,
        ))
    })
}

/// When a Job finished: `status.completionTime` for a Job that completed, or the `Failed`
/// condition's `lastTransitionTime` for one that failed (a failed Job never gets a completion
/// time). `None` while it still runs.
fn finished_at(job: &Job) -> Option<String> {
    let status = job.status.as_ref()?;
    if let Some(time) = status.completion_time.as_ref() {
        return Some(time.0.to_string());
    }
    status
        .conditions
        .iter()
        .flatten()
        .find(|condition| condition.type_ == "Failed" && condition.status == "True")
        .and_then(|condition| condition.last_transition_time.as_ref())
        .map(|time| time.0.to_string())
}

/// The `status.maintenance` body of a merge patch. Every key is written, and a count the log did
/// not report is written as `null`: JSON merge patch keeps a key it is not sent, so an omitted
/// count would leave the previous run's number next to the new result (operator#516). The typed
/// [`MaintenanceStatus`] still leaves a `None` field out on the wire; only this patch is explicit.
pub fn maintenance_patch(maintenance: &MaintenanceStatus) -> serde_json::Value {
    serde_json::json!({
        "lastRun": maintenance.last_run,
        "lastResult": maintenance.last_result,
        "tablesDone": maintenance.tables_done,
        "tablesFailed": maintenance.tables_failed,
    })
}

/// The newest finished Job of this catalog's CronJob and its summary, if it has one, and whether
/// any Job of the catalog exists at all. The caller tells "a run is in progress" (a Job, no verdict
/// yet) from "nothing is left on the cluster" (a deleted Job, so a stale verdict must go). A Job is
/// finished when it completed or failed (operator#507); a failed Job has no `completionTime`.
async fn last_maintenance(
    ctx: &Context,
    namespace: &str,
    catalog: &str,
) -> Result<(bool, Option<MaintenanceStatus>), kube::Error> {
    let jobs: Api<Job> = Api::namespaced(ctx.client.clone(), namespace);
    let selector = format!("stardelt.io/catalog={catalog}");
    let items = jobs
        .list(&ListParams::default().labels(&selector))
        .await?
        .items;
    let any = !items.is_empty();
    let mut done: Vec<(String, Job)> = items
        .into_iter()
        .filter_map(|job| finished_at(&job).map(|at| (at, job)))
        .collect();
    done.sort_by(|a, b| a.0.cmp(&b.0));
    let Some((finished, job)) = done.pop() else {
        return Ok((any, None));
    };
    let status = job.status.clone().unwrap_or_default();
    let result = if status.succeeded.unwrap_or(0) > 0 {
        "Succeeded"
    } else {
        "Failed"
    };
    let summary = pod_summary(
        ctx,
        namespace,
        job.metadata.name.as_deref().unwrap_or_default(),
    )
    .await;
    Ok((
        true,
        Some(MaintenanceStatus {
            last_run: Some(finished),
            last_result: Some(result.to_string()),
            tables_done: summary.map(|(done, _)| done),
            tables_failed: summary.map(|(_, failed)| failed),
        }),
    ))
}

/// The pod log of one Job's pod, parsed with [`parse_summary`]. A refusal (the pod was already
/// deleted, the log is gone) is not a reconcile failure: the counts are simply absent.
async fn pod_summary(ctx: &Context, namespace: &str, job: &str) -> Option<(i64, i64)> {
    let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), namespace);
    let selector = format!("job-name={job}");
    let pod = pods
        .list(&ListParams::default().labels(&selector))
        .await
        .ok()?
        .items
        .into_iter()
        .next()?;
    let log = pods
        .logs(
            &pod.metadata.name?,
            &LogParams {
                container: Some("maintenance".to_string()),
                ..LogParams::default()
            },
        )
        .await
        .ok()?;
    parse_summary(&log)
}

fn catalog_owner(catalog: &Catalog) -> OwnerReference {
    OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "Catalog".into(),
        name: catalog.name_any(),
        uid: catalog.uid().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }
}

/// `token_url` for this platform: the contract's `tokenEndpoint` (#611) when it is there, else
/// the pre-#611 derivation (external issuer, or the in-cluster Keycloak).
pub(crate) fn token_endpoint(identity: Option<&ConfigMap>) -> String {
    let data = identity.and_then(|c| c.data.as_ref());
    if let Some(endpoint) = data.and_then(|d| d.get("tokenEndpoint")) {
        return endpoint.clone();
    }
    let external = data.is_some_and(|d| d.contains_key("provider"));
    let issuer = data.and_then(|d| d.get("issuerUrl")).map(String::as_str);
    token_url(if external { issuer } else { None })
}

/// What to say about a principal that exists but is not ready: its own reason and message when
/// it has one, and the Secret it should have written otherwise (operator#583).
fn principal_not_ready_detail(principal: &str, sp: &ServicePrincipal) -> String {
    let detail = sp
        .status
        .as_ref()
        .and_then(|status| status.conditions.iter().find(|c| c.status != "True"))
        .map(|c| match (c.reason.as_deref(), c.message.as_deref()) {
            (Some(reason), Some(message)) => format!("{reason}: {message}"),
            (Some(reason), None) => reason.to_string(),
            (None, Some(message)) => message.to_string(),
            (None, None) => "no condition says why".to_string(),
        });
    match detail {
        Some(detail) => format!("{principal} is not ready: {detail}"),
        None => format!("{principal} is not ready: Secret sp-{principal} is missing or incomplete"),
    }
}

/// The status merge-patch, with the live `resourceVersion` so a concurrent writer
/// (the access-sync job owns `CatalogReady`/`GrantsReady`/`Drift`) gets 409 instead of
/// losing a condition.
fn status_patch_body(
    status: &serde_json::Value,
    resource_version: Option<&str>,
) -> serde_json::Value {
    let mut body = serde_json::json!({ "status": status });
    if let Some(version) = resource_version {
        body["metadata"] = serde_json::json!({ "resourceVersion": version });
    }
    body
}

fn is_conflict(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(response) if response.code == 409)
}

/// One `Catalog` -> one `maint-<catalog>` CronJob. On a missing `pipeline-<owner>` principal the
/// condition says so and nothing is applied (the principal controller creates it).
pub async fn reconcile_catalog(
    catalog: Arc<Catalog>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    reconcile_catalog_with_lookup(catalog, ctx, |name| std::env::var(name).ok()).await
}

/// [`reconcile_catalog`] with an injected environment lookup, so tests can prove a
/// digest-pinned CLI override reaches the CronJob without mutating the process environment.
pub(crate) async fn reconcile_catalog_with_lookup<F>(
    catalog: Arc<Catalog>,
    ctx: Arc<Context>,
    lookup: F,
) -> Result<Action, kube::Error>
where
    F: Fn(&str) -> Option<String>,
{
    let image = image_with(lookup);
    let namespace = catalog.namespace().unwrap_or_default();
    let name = catalog.name_any();
    let owner = catalog.spec.owner.clone();
    let principal = format!("pipeline-{owner}");

    let cron_jobs: Api<CronJob> = Api::namespaced(ctx.client.clone(), &namespace);
    let existing = catalog
        .status
        .as_ref()
        .map(|s| s.conditions.clone())
        .unwrap_or_default();
    let now = now_rfc3339();
    let condition = if catalog.spec.source == CatalogSource::External {
        // #71 Option A: an external catalog is read-only in Trino and backed by a remote
        // Iceberg REST catalog, so it permanently skips local Lakekeeper maintenance.
        delete_ignoring_not_found(&cron_jobs, &job_name(&name)).await?;
        set_condition(
            &existing,
            "MaintenanceReady",
            "False",
            "ExternalCatalog",
            Some("external catalogs have no local maintenance".to_string()),
            catalog.metadata.generation,
            &now,
        )
    } else {
        let identity: Option<ConfigMap> = Api::namespaced(ctx.client.clone(), &namespace)
            .get_opt("stardelt-identity")
            .await?;
        let principals: Api<ServicePrincipal> = Api::namespaced(ctx.client.clone(), &namespace);
        match principals.get_opt(&principal).await? {
            None => {
                delete_ignoring_not_found(&cron_jobs, &job_name(&name)).await?;
                set_condition(
                    &existing,
                    "MaintenanceReady",
                    "False",
                    "NoRunner",
                    Some(format!(
                        "create ServicePrincipal {principal} to run maintenance"
                    )),
                    catalog.metadata.generation,
                    &now,
                )
            }
            Some(sp) if !sp.status.as_ref().is_some_and(|status| status.ready) => {
                delete_ignoring_not_found(&cron_jobs, &job_name(&name)).await?;
                set_condition(
                    &existing,
                    "MaintenanceReady",
                    "False",
                    "RunnerNotReady",
                    Some(principal_not_ready_detail(&principal, &sp)),
                    catalog.metadata.generation,
                    &now,
                )
            }
            Some(_) => {
                let job = cron_job(
                    &namespace,
                    &name,
                    &owner,
                    &catalog.spec.maintenance,
                    &token_endpoint(identity.as_ref()),
                    &catalog_owner(&catalog),
                    &image,
                );
                crate::objects::apply(&ctx.client, &namespace, &job, false).await?;
                set_condition(
                    &existing,
                    "MaintenanceReady",
                    "True",
                    "Scheduled",
                    Some(format!(
                        "{} on {}",
                        job_name(&name),
                        effective_schedule(&name, &catalog.spec.maintenance)
                    )),
                    catalog.metadata.generation,
                    &now,
                )
            }
        }
    };

    let (job_exists, maintenance) = last_maintenance(&ctx, &namespace, &name).await?;

    let conditions = merge_condition(&existing, condition.clone());
    let observed = catalog.metadata.generation;
    let api: Api<Catalog> = Api::namespaced(ctx.client.clone(), &namespace);
    let mut status = serde_json::json!({
        "conditions": conditions,
        "observedGeneration": observed,
    });
    if let Some(maintenance) = maintenance {
        status["maintenance"] = maintenance_patch(&maintenance);
    } else if !job_exists {
        // The newest run's Job was deleted (history limit, a TTL, or by hand): the old verdict
        // describes nothing on the cluster. Merge patch removes a key whose value is null.
        status["maintenance"] = serde_json::Value::Null;
    }
    if status_is_current(catalog.status.as_ref(), &status) {
        tracing::debug!(
            catalog = %name,
            %namespace,
            "maintenance status unchanged; no status patch"
        );
        // The Job is watched by label (controller::catalog_of_job), so a finished run reconciles
        // at once; this requeue is the safety resync.
        return Ok(Action::requeue(Duration::from_secs(300)));
    }
    let body = status_patch_body(&status, catalog.metadata.resource_version.as_deref());
    let patch = api
        .patch_status(
            &name,
            &kube::api::PatchParams::default(),
            &kube::api::Patch::Merge(body),
        )
        .await;
    match patch {
        Ok(_) => {
            crate::metrics::record_status_write("catalog");
        }
        Err(error) if is_conflict(&error) => {
            // The access-sync job wrote a condition between our GET and our PATCH: re-read,
            // merge our condition into the fresh list and carry the fresh `resourceVersion`.
            let fresh: Catalog = api.get(&name).await?;
            let fresh_existing = fresh
                .status
                .as_ref()
                .map(|status| status.conditions.clone())
                .unwrap_or_default();
            let mut fresh_status = status.clone();
            fresh_status["conditions"] =
                serde_json::json!(merge_condition(&fresh_existing, condition));
            api.patch_status(
                &name,
                &kube::api::PatchParams::default(),
                &kube::api::Patch::Merge(status_patch_body(
                    &fresh_status,
                    fresh.metadata.resource_version.as_deref(),
                )),
            )
            .await?;
            crate::metrics::record_status_write("catalog");
        }
        Err(error) => return Err(error),
    }
    tracing::info!(catalog = %name, %namespace, "reconciled maintenance job");
    // The Job is watched by label (controller::catalog_of_job), so a finished run reconciles at
    // once; this requeue is the safety resync.
    Ok(Action::requeue(Duration::from_secs(300)))
}

/// Whether the `Catalog` already carries the status this reconcile would write, under merge-patch
/// semantics: only the keys `next` names are compared (see `conditions::status_is_current`). An
/// unchanged status must not be patched: the write moves `metadata.resourceVersion`, the watch
/// delivers an "object updated" event and the controller reconciles again at once (stardelt#272).
fn status_is_current(current: Option<&CatalogDomainStatus>, next: &serde_json::Value) -> bool {
    crate::conditions::status_is_current(current, next)
}

pub fn error_policy<K>(_object: Arc<K>, error: &kube::Error, _ctx: Arc<Context>) -> Action {
    tracing::warn!(error = %error, "maintenance reconcile failed");
    Action::requeue(Duration::from_secs(30))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::{CatalogDomainStatus, Condition, ExternalCatalogSpec, MaintenanceSpec};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
    use kube::Client;
    use std::sync::Mutex;

    fn catalog() -> Catalog {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": {
                "name": "mobility",
                "namespace": "data",
                "uid": "uid-1",
                "generation": 3
            },
            "spec": { "lakehouseRef": { "name": "main" }, "owner": "analytics" },
            "status": {
                "conditions": [
                    { "type": "CatalogReady", "status": "True" }
                ]
            }
        }))
        .expect("deserialize Catalog")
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

    fn ctx(client: Client) -> Arc<Context> {
        Arc::new(Context::new(
            client,
            Arc::new(crate::helm::testing::RecordingRunner::default()),
        ))
    }

    /// A `Catalog` with its pipeline principal applies `maint-<catalog>` and writes
    /// `MaintenanceReady` without dropping the access-sync condition.
    #[tokio::test]
    async fn a_catalog_with_a_pipeline_principal_applies_the_job_and_one_condition() {
        let (client, requests) = mock_client(|method, path, _body| {
            if method == "GET" && path.ends_with("/configmaps/stardelt-identity") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"issuerUrl":"https://id.example.com/realms/stardelt"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/serviceprincipals/pipeline-analytics") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"ServicePrincipal","metadata":{"name":"pipeline-analytics","namespace":"data"},"spec":{"ownerGroup":"analytics"},"status":{"ready":true}}"#.into(),
                );
            }
            if method == "PATCH" && path.contains("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.into(),
                );
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics"},"status":{"conditions":[{"type":"CatalogReady","status":"True"},{"type":"MaintenanceReady","status":"True"}]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        });
        let action = reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        assert_eq!(action, Action::requeue(Duration::from_secs(300)));
        let log = requests.lock().expect("requests").join("\n");
        assert!(
            log.contains("PATCH /apis/batch/v1/namespaces/data/cronjobs/maint-mobility"),
            "{log}"
        );
        let status = log
            .lines()
            .find(|line| line.contains("/status"))
            .unwrap_or_else(|| panic!("no status patch\n{log}"));
        assert!(
            status.starts_with(
                "PATCH /apis/stardelt.io/v1alpha1/namespaces/data/catalogs/mobility/status"
            ),
            "{status}"
        );
        assert!(status.contains("\"MaintenanceReady\""), "{status}");
        assert!(status.contains("\"CatalogReady\""), "{status}");
        assert!(status.contains("\"observedGeneration\":3"), "{status}");
    }

    #[tokio::test]
    async fn a_pinned_cli_override_reaches_the_maintenance_cron_job() {
        let pinned = "ghcr.io/stardelt/stardelt-cli:v0.0.5@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let (client, requests) = mock_client(|method, path, _body| {
            if method == "GET" && path.ends_with("/configmaps/stardelt-identity") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"issuerUrl":"https://id.example.com/realms/stardelt"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/serviceprincipals/pipeline-analytics") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"ServicePrincipal","metadata":{"name":"pipeline-analytics","namespace":"data"},"spec":{"ownerGroup":"analytics"},"status":{"ready":true}}"#.into(),
                );
            }
            if method == "PATCH" && path.contains("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.into(),
                );
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics"},"status":{"conditions":[{"type":"CatalogReady","status":"True"},{"type":"MaintenanceReady","status":"True"}]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        });
        reconcile_catalog_with_lookup(Arc::new(catalog()), ctx(client), |_| {
            Some(pinned.to_string())
        })
        .await
        .expect("reconcile");
        let log = requests.lock().expect("requests").join("\n");
        let applied = log
            .lines()
            .find(|line| {
                line.starts_with("PATCH /apis/batch/v1/namespaces/data/cronjobs/maint-mobility")
            })
            .unwrap_or_else(|| panic!("no CronJob patch\n{log}"));
        let body = applied.splitn(3, ' ').nth(2).expect("the patch body");
        let document: serde_json::Value = serde_json::from_str(body).expect("JSON body");
        assert_eq!(
            document["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["image"],
            serde_json::json!(pinned)
        );
    }

    /// Without `pipeline-<owner>` the condition says so and the CronJob it left is removed.
    #[tokio::test]
    async fn a_missing_pipeline_principal_writes_no_runner_and_removes_the_job() {
        let (client, requests) = mock_client(|method, path, _body| {
            if method == "GET" && path.ends_with("/configmaps/stardelt-identity") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"issuerUrl":"https://id.example.com/realms/stardelt"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/serviceprincipals/pipeline-analytics") {
                return (
                    404,
                    r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}"#.into(),
                );
            }
            if method == "DELETE" && path.ends_with("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.into(),
                );
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics"},"status":{"conditions":[]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        });
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let log = requests.lock().expect("requests").join("\n");
        assert!(
            log.contains("DELETE /apis/batch/v1/namespaces/data/cronjobs/maint-mobility"),
            "{log}"
        );
        assert!(
            !log.contains("PATCH /apis/batch/v1/namespaces/data/cronjobs/"),
            "{log}"
        );
        let status = log
            .lines()
            .find(|line| line.contains("/status"))
            .unwrap_or_else(|| panic!("no status patch\n{log}"));
        assert!(status.contains("\"NoRunner\""), "{status}");
        assert!(status.contains("\"MaintenanceReady\""), "{status}");
    }

    /// A principal that exists but is not ready does not get a schedule: the condition carries
    /// its own reason, and any CronJob left from an earlier ready principal is removed.
    #[tokio::test]
    async fn an_unready_pipeline_principal_writes_runner_not_ready_and_removes_the_job() {
        let (client, requests) = mock_client(|method, path, _body| {
            if method == "GET" && path.ends_with("/configmaps/stardelt-identity") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"issuerUrl":"https://id.example.com/realms/stardelt"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/serviceprincipals/pipeline-analytics") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"ServicePrincipal","metadata":{"name":"pipeline-analytics","namespace":"data"},"spec":{"ownerGroup":"analytics"},"status":{"ready":false,"conditions":[{"type":"Ready","status":"False","reason":"ClientNotSetUp","message":"the identity provider has no client for this principal yet"}]}}"#.into(),
                );
            }
            if method == "DELETE" && path.ends_with("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.into(),
                );
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics"},"status":{"conditions":[]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        });
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let log = requests.lock().expect("requests").join("\n");
        assert!(
            log.contains("DELETE /apis/batch/v1/namespaces/data/cronjobs/maint-mobility"),
            "{log}"
        );
        assert!(
            !log.contains("PATCH /apis/batch/v1/namespaces/data/cronjobs/"),
            "{log}"
        );
        let status = log
            .lines()
            .find(|line| line.contains("/status"))
            .unwrap_or_else(|| panic!("no status patch\n{log}"));
        assert!(status.contains("\"RunnerNotReady\""), "{status}");
        assert!(status.contains("ClientNotSetUp"), "{status}");
        assert!(!status.contains("\"Scheduled\""), "{status}");
    }

    /// An external catalog gets no local maintenance CronJob (and a left-over one is removed).
    #[tokio::test]
    async fn an_external_catalog_has_no_maintenance_job() {
        let (client, requests) = mock_client(|method, path, _body| {
            if method == "DELETE" && path.ends_with("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.into(),
                );
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics","source":"external","external":{"connectionRef":"prod"}},"status":{"conditions":[]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        });
        let mut external = catalog();
        external.spec.source = CatalogSource::External;
        external.spec.external = Some(ExternalCatalogSpec {
            connection_ref: "prod".to_string(),
            read_only: true,
            environment: None,
        });
        reconcile_catalog(Arc::new(external), ctx(client))
            .await
            .expect("reconcile");
        let log = requests.lock().expect("requests").join("\n");
        assert!(
            log.contains("DELETE /apis/batch/v1/namespaces/data/cronjobs/maint-mobility"),
            "{log}"
        );
        assert!(
            !log.contains("PATCH /apis/batch/v1/namespaces/data/cronjobs/"),
            "{log}"
        );
        let status = log
            .lines()
            .find(|line| line.contains("/status"))
            .unwrap_or_else(|| panic!("no status patch\n{log}"));
        assert!(status.contains("\"ExternalCatalog\""), "{status}");
        assert!(status.contains("\"MaintenanceReady\""), "{status}");
        assert!(!status.contains("\"Scheduled\""), "{status}");
    }

    #[test]
    fn the_status_patch_carries_the_resource_version() {
        let with_version = status_patch_body(&serde_json::json!({"conditions": []}), Some("42"));
        assert_eq!(
            with_version,
            serde_json::json!({
                "status": {"conditions": []},
                "metadata": {"resourceVersion": "42"},
            })
        );
        let without_version = status_patch_body(&serde_json::json!({"conditions": []}), None);
        assert_eq!(
            without_version,
            serde_json::json!({"status": {"conditions": []}})
        );
    }

    #[test]
    fn a_409_is_a_conflict() {
        // kube 5.1 carries the API status as `Box<Status>` (the ticket's `ErrorResponse`
        // field list is kube 4; the compile error named `details`, `metadata` and `Box`).
        let api_error = |code: u16| {
            kube::Error::Api(
                kube::core::Status {
                    code,
                    message: "conflict".into(),
                    ..Default::default()
                }
                .boxed(),
            )
        };
        assert!(is_conflict(&api_error(409)));
        assert!(!is_conflict(&api_error(422)));
    }

    #[test]
    fn merge_condition_keeps_the_transition_time_while_the_status_holds() {
        let existing = vec![Condition {
            type_: "MaintenanceReady".into(),
            status: "True".into(),
            reason: Some("Scheduled".into()),
            message: Some("maint-mobility on 0 2 * * *".into()),
            last_transition_time: Some("2026-01-01T00:00:00Z".into()),
            observed_generation: Some(3),
        }];
        let next = Condition {
            type_: "MaintenanceReady".into(),
            status: "True".into(),
            reason: Some("Scheduled".into()),
            message: Some("maint-mobility on 44 2 * * *".into()),
            last_transition_time: Some("2026-11-19T08:10:00Z".into()),
            observed_generation: Some(3),
        };
        let merged = merge_condition(&existing, next);
        let condition = merged.last().expect("the merged condition");
        assert_eq!(
            condition.last_transition_time.as_deref(),
            Some("2026-01-01T00:00:00Z"),
            "an unchanged status keeps the old transition time"
        );
        assert_eq!(
            condition.message.as_deref(),
            Some("maint-mobility on 44 2 * * *"),
            "every other field comes from next"
        );
    }

    #[test]
    fn merge_condition_moves_the_transition_time_when_the_status_changes() {
        let existing = vec![Condition {
            type_: "MaintenanceReady".into(),
            status: "True".into(),
            reason: Some("Scheduled".into()),
            message: None,
            last_transition_time: Some("2026-01-01T00:00:00Z".into()),
            observed_generation: Some(3),
        }];
        let next = Condition {
            type_: "MaintenanceReady".into(),
            status: "False".into(),
            reason: Some("NoRunner".into()),
            message: None,
            last_transition_time: Some("2026-11-19T08:10:00Z".into()),
            observed_generation: Some(3),
        };
        let merged = merge_condition(&existing, next);
        let condition = merged.last().expect("the merged condition");
        assert_eq!(condition.status, "False");
        assert_eq!(
            condition.last_transition_time.as_deref(),
            Some("2026-11-19T08:10:00Z"),
            "a status change takes next's transition time"
        );
    }

    #[test]
    fn the_maintenance_condition_reuses_the_transition_time_while_the_status_holds() {
        let existing = vec![Condition {
            type_: "MaintenanceReady".into(),
            status: "True".into(),
            reason: Some("Scheduled".into()),
            message: Some("maint-mobility on 0 3 * * *".into()),
            last_transition_time: Some("2026-01-01T00:00:00Z".into()),
            observed_generation: Some(3),
        }];
        let next = set_condition(
            &existing,
            "MaintenanceReady",
            "True",
            "Scheduled",
            Some("maint-mobility on 0 3 * * *".into()),
            Some(3),
            "2026-11-20T05:00:00Z",
        );
        assert_eq!(
            next.last_transition_time.as_deref(),
            Some("2026-01-01T00:00:00Z")
        );
    }

    /// The API of a reconcile that applies `maint-mobility`: the identity ConfigMap, the pipeline
    /// principal, the CronJob, the catalog's Jobs (`jobs`), their Pods (`pods`) and one pod log.
    fn maintenance_client(
        jobs: String,
        pods: String,
        log: String,
    ) -> (Client, Arc<Mutex<Vec<String>>>) {
        mock_client(move |method, path, _body| {
            if method == "GET" && path.ends_with("/configmaps/stardelt-identity") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"issuerUrl":"https://id.example.com/realms/stardelt"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/serviceprincipals/pipeline-analytics") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"ServicePrincipal","metadata":{"name":"pipeline-analytics","namespace":"data"},"spec":{"ownerGroup":"analytics"},"status":{"ready":true}}"#.into(),
                );
            }
            if method == "PATCH" && path.contains("/cronjobs/maint-mobility") {
                return (
                    200,
                    r#"{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"maint-mobility","namespace":"data"}}"#.into(),
                );
            }
            if method == "GET" && path.ends_with("/jobs") {
                return (200, jobs.clone());
            }
            if method == "GET" && path.ends_with("/pods") {
                return (200, pods.clone());
            }
            if method == "GET" && path.ends_with("/log") {
                return (200, log.clone());
            }
            if method == "PATCH" && path.ends_with("/status") {
                return (
                    200,
                    r#"{"apiVersion":"stardelt.io/v1alpha1","kind":"Catalog","metadata":{"name":"mobility","namespace":"data"},"spec":{"lakehouseRef":{"name":"main"},"owner":"analytics"},"status":{"conditions":[]}}"#.into(),
                );
            }
            (
                200,
                r#"{"kind":"Status","apiVersion":"v1","status":"Success"}"#.into(),
            )
        })
    }

    fn one_failed_job() -> String {
        r#"{"apiVersion":"batch/v1","kind":"JobList","items":[{"metadata":{"name":"maint-mobility-abc","namespace":"data","labels":{"stardelt.io/catalog":"mobility"}},"status":{"failed":1,"conditions":[{"type":"Failed","status":"True","lastTransitionTime":"2026-11-10T09:28:56Z"}]}}]}"#.to_string()
    }

    fn one_pod() -> String {
        r#"{"apiVersion":"v1","kind":"PodList","items":[{"metadata":{"name":"maint-mobility-abc-x1","namespace":"data"}}]}"#.to_string()
    }

    fn status_patch(requests: &Arc<Mutex<Vec<String>>>) -> String {
        let log = requests.lock().expect("requests").join("\n");
        log.lines()
            .find(|line| line.contains("/status"))
            .unwrap_or_else(|| panic!("no status patch\n{log}"))
            .to_string()
    }

    #[test]
    fn a_run_without_a_summary_sends_null_counts() {
        let patch = maintenance_patch(&MaintenanceStatus {
            last_run: Some("2026-11-10T09:28:56Z".to_string()),
            last_result: Some("Failed".to_string()),
            tables_done: None,
            tables_failed: None,
        });
        assert!(patch.get("tablesDone").is_some(), "{patch}");
        assert!(patch.get("tablesFailed").is_some(), "{patch}");
        assert_eq!(patch["tablesDone"], serde_json::Value::Null, "{patch}");
        assert_eq!(patch["tablesFailed"], serde_json::Value::Null, "{patch}");
        assert_eq!(patch["lastResult"], "Failed", "{patch}");
    }

    /// A failed Job whose pod printed no summary must clear the previous run's counts: a merge
    /// patch that omits them keeps the old numbers next to the new `lastResult` (operator#516).
    #[tokio::test]
    async fn a_failed_run_without_a_summary_clears_the_previous_counts() {
        let (client, requests) = maintenance_client(one_failed_job(), one_pod(), String::new());
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let status = status_patch(&requests);
        assert!(status.contains("\"lastResult\":\"Failed\""), "{status}");
        assert!(status.contains("\"tablesDone\":null"), "{status}");
        assert!(status.contains("\"tablesFailed\":null"), "{status}");
    }

    /// The same path with a summary line keeps the counts it printed.
    #[tokio::test]
    async fn a_run_with_a_summary_keeps_its_counts() {
        let log = "{\"catalog\":\"mobility\",\"tablesDone\":2,\"tablesFailed\":0}\n".to_string();
        let (client, requests) = maintenance_client(one_failed_job(), one_pod(), log);
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let status = status_patch(&requests);
        assert!(status.contains("\"tablesDone\":2"), "{status}");
        assert!(status.contains("\"tablesFailed\":0"), "{status}");
    }

    /// A verdict whose Job was deleted (history limit, a TTL, by hand) describes nothing on the
    /// cluster, so the merge patch sends `null` and removes the key (operator#519).
    #[tokio::test]
    async fn no_job_at_all_clears_the_maintenance_status() {
        let (client, requests) = maintenance_client(
            r#"{"apiVersion":"batch/v1","kind":"JobList","items":[]}"#.to_string(),
            r#"{"apiVersion":"v1","kind":"PodList","items":[]}"#.to_string(),
            String::new(),
        );
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let status = status_patch(&requests);
        assert!(status.contains("\"maintenance\":null"), "{status}");
    }

    /// A run in progress must not wipe the previous verdict: a Job exists, it simply has no
    /// result yet (operator#519).
    #[tokio::test]
    async fn a_running_job_keeps_the_previous_status() {
        let (client, requests) = maintenance_client(
            r#"{"apiVersion":"batch/v1","kind":"JobList","items":[{"metadata":{"name":"maint-mobility-now","namespace":"data","labels":{"stardelt.io/catalog":"mobility"}},"status":{"active":1}}]}"#.to_string(),
            r#"{"apiVersion":"v1","kind":"PodList","items":[]}"#.to_string(),
            String::new(),
        );
        reconcile_catalog(Arc::new(catalog()), ctx(client))
            .await
            .expect("reconcile");
        let status = status_patch(&requests);
        assert!(!status.contains("\"maintenance\""), "{status}");
    }

    /// A catalog whose status already holds what a reconcile against [`maintenance_client`]'s
    /// ready principal and [`one_failed_job`] computes: the same `MaintenanceReady` condition and
    /// the same maintenance result, including the run's counts.
    fn catalog_with_the_current_maintenance_status() -> Catalog {
        let mut catalog = catalog();
        catalog.status = Some(
            serde_json::from_value(serde_json::json!({
                "conditions": [
                    { "type": "CatalogReady", "status": "True" },
                    {
                        "type": "MaintenanceReady",
                        "status": "True",
                        "reason": "Scheduled",
                        "message": "maint-mobility on 44 2 * * *",
                        "lastTransitionTime": "2026-01-01T00:00:00Z",
                        "observedGeneration": 3
                    }
                ],
                "observedGeneration": 3,
                "maintenance": {
                    "lastRun": "2026-11-10T09:28:56Z",
                    "lastResult": "Failed",
                    "tablesDone": 2,
                    "tablesFailed": 0
                }
            }))
            .expect("deserialize a Catalog status"),
        );
        catalog
    }

    /// A pass that changes nothing must not write the status: the write moves
    /// `metadata.resourceVersion`, the watch reports "object updated" and the controller
    /// reconciles again at once (stardelt#272).
    #[tokio::test]
    async fn an_unchanged_catalog_sends_no_status_patch() {
        let log = "{\"catalog\":\"mobility\",\"tablesDone\":2,\"tablesFailed\":0}\n".to_string();
        let (client, requests) = maintenance_client(one_failed_job(), one_pod(), log);
        let action = reconcile_catalog(
            Arc::new(catalog_with_the_current_maintenance_status()),
            ctx(client),
        )
        .await
        .expect("reconcile");
        assert_eq!(action, Action::requeue(Duration::from_secs(300)));
        let log = requests.lock().expect("requests").join("\n");
        assert!(
            !log.contains(
                "PATCH /apis/stardelt.io/v1alpha1/namespaces/data/catalogs/mobility/status"
            ),
            "an unchanged status must not be patched\n{log}"
        );
        assert!(
            log.contains("PATCH /apis/batch/v1/namespaces/data/cronjobs/maint-mobility"),
            "the CronJob is still applied\n{log}"
        );
    }

    fn owner() -> OwnerReference {
        OwnerReference {
            api_version: "stardelt.io/v1alpha1".into(),
            kind: "Catalog".into(),
            name: "mobility".into(),
            uid: "uid-1".into(),
            ..OwnerReference::default()
        }
    }

    #[test]
    fn the_default_schedule_is_staggered_by_catalog_name() {
        // The nine catalogs on the dev cluster (operator#490): with the default schedule they
        // all fired at 02:00:00Z. They must now start in different minutes, and the values must
        // not drift between releases (a changed hash re-schedules everyone).
        let spec = MaintenanceSpec::default();
        let expected = [
            ("mobility", "44 2 * * *"),
            ("mobilitylab", "28 2 * * *"),
            ("mobilityref", "17 2 * * *"),
            ("qaenergy", "3 2 * * *"),
            ("qaenergylab", "6 2 * * *"),
            ("qaenergyref", "28 2 * * *"),
            ("retail", "44 2 * * *"),
            ("retaillab", "15 2 * * *"),
            ("retailref", "40 2 * * *"),
        ];
        for (catalog, schedule) in expected {
            assert_eq!(effective_schedule(catalog, &spec), schedule, "{catalog}");
        }
        let minutes: std::collections::BTreeSet<String> = expected
            .iter()
            .map(|(catalog, _)| effective_schedule(catalog, &spec))
            .collect();
        assert!(
            minutes.len() >= 7,
            "the nine catalogs must spread over the hour, got {minutes:?}"
        );
        assert!(
            !minutes.contains("0 2 * * *"),
            "no catalog may keep the unstaggered default"
        );
    }

    #[test]
    fn an_explicit_schedule_is_kept_verbatim() {
        let spec = MaintenanceSpec {
            schedule: "15 4 * * 1".to_string(),
            ..MaintenanceSpec::default()
        };
        assert_eq!(effective_schedule("mobility", &spec), "15 4 * * 1");
    }

    #[test]
    fn the_job_runs_daily_as_the_teams_pipeline_principal() {
        let job = cron_job(
            "stardelt",
            "mobility",
            "analytics",
            &MaintenanceSpec::default(),
            &token_url(None),
            &owner(),
            IMAGE,
        );
        assert_eq!(job.metadata.name.as_deref(), Some("maint-mobility"));
        let spec = job.spec;
        assert_eq!(spec.schedule, "44 2 * * *");
        assert_eq!(spec.concurrency_policy.as_deref(), Some("Forbid"));

        let pod = spec.job_template.spec.unwrap().template.spec.unwrap();
        let container = &pod.containers[0];
        assert_eq!(container.image.as_deref(), Some(IMAGE));
        assert_eq!(
            container.command.as_ref().unwrap(),
            &vec![
                "stardelt".to_string(),
                "maintenance".to_string(),
                "run".to_string(),
                "--catalog".to_string(),
                "mobility".to_string()
            ]
        );
        let env = container.env.as_ref().unwrap();
        let value = |name: &str| {
            env.iter()
                .find(|e| e.name == name)
                .and_then(|e| e.value.clone())
        };
        assert_eq!(
            value("PIPELINE_CLIENT_ID").as_deref(),
            Some("sp-pipeline-analytics")
        );
        assert_eq!(
            value("PIPELINE_TOKEN_URL").as_deref(),
            Some("http://keycloak:8080/realms/stardelt/protocol/openid-connect/token")
        );
        let secret = env
            .iter()
            .find(|e| e.name == "PIPELINE_CLIENT_SECRET")
            .and_then(|e| e.value_from.as_ref())
            .and_then(|v| v.secret_key_ref.as_ref())
            .unwrap();
        assert_eq!(secret.name, "sp-pipeline-analytics");
        assert_eq!(secret.key, "client-secret");
        assert_eq!(
            value("REQUESTS_CA_BUNDLE").as_deref(),
            Some("/etc/stardelt/trino-ca/ca.crt")
        );

        assert_eq!(pod.volumes.as_ref().unwrap()[0].name, "trino-ca");
        assert_eq!(
            container.volume_mounts.as_ref().unwrap()[0].mount_path,
            "/etc/stardelt/trino-ca"
        );
        assert_eq!(
            job.metadata.owner_references.as_ref().unwrap()[0].name,
            "mobility"
        );
    }

    #[test]
    fn the_maintenance_pod_declares_run_as_non_root() {
        let job = cron_job(
            "stardelt",
            "mobility",
            "analytics",
            &MaintenanceSpec::default(),
            &token_url(None),
            &owner(),
            IMAGE,
        );
        let pod = job.spec.job_template.spec.unwrap().template.spec.unwrap();
        let pod_security = pod.security_context.expect("a pod-level securityContext");
        assert_eq!(
            pod_security.run_as_non_root,
            Some(true),
            "Pod Security restricted requires runAsNonRoot on the pod or the container"
        );
        // The container keeps its own three fields.
        let container_security = pod.containers[0]
            .security_context
            .as_ref()
            .expect("the container securityContext stays");
        assert_eq!(container_security.allow_privilege_escalation, Some(false));
        assert_eq!(
            container_security
                .capabilities
                .as_ref()
                .unwrap()
                .drop
                .as_ref()
                .unwrap(),
            &vec!["ALL".to_string()]
        );
        assert_eq!(
            container_security.seccomp_profile.as_ref().unwrap().type_,
            "RuntimeDefault"
        );
    }

    #[test]
    fn the_cli_image_override_requires_a_pinned_digest_of_the_cli_repository() {
        let pinned = "ghcr.io/stardelt/stardelt-cli:v0.0.5@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        assert_eq!(
            crate::provision::image_with_override(
                IMAGE_OVERRIDE_ENV,
                None,
                IMAGE,
                IMAGE_REPOSITORY
            ),
            IMAGE
        );
        assert_eq!(
            crate::provision::image_with_override(
                IMAGE_OVERRIDE_ENV,
                Some(""),
                IMAGE,
                IMAGE_REPOSITORY
            ),
            IMAGE
        );
        assert_eq!(
            crate::provision::image_with_override(
                IMAGE_OVERRIDE_ENV,
                Some(pinned),
                IMAGE,
                IMAGE_REPOSITORY
            ),
            pinned
        );
        assert_eq!(image_with(|_| Some(pinned.to_string())), pinned);
        assert_eq!(image_with(|_| None), IMAGE);
        for rejected in [
            "ghcr.io/stardelt/stardelt-cli:latest",
            "ghcr.io/stardelt/stardelt-cli:v0.0.5",
            "ghcr.io/stardelt/stardelt-cli:v0.0.5@sha256:1234",
            "docker.io/attacker/stardelt-cli:v0.0.5@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        ] {
            assert_eq!(
                crate::provision::image_with_override(
                    IMAGE_OVERRIDE_ENV,
                    Some(rejected),
                    IMAGE,
                    IMAGE_REPOSITORY
                ),
                IMAGE,
                "{rejected} must be rejected"
            );
        }
        assert!(IMAGE.contains("@sha256:"));
    }

    #[test]
    fn the_maintenance_cli_is_pinned_by_digest() {
        assert!(
            IMAGE.contains("@sha256:"),
            "the maintenance CronJob must run a digest, not the mutable dev tag: {IMAGE}"
        );
    }

    #[test]
    fn the_policy_is_the_crd_json_the_cli_reads() {
        let json = policy_json(&MaintenanceSpec::default());
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["schedule"], "0 2 * * *");
        assert_eq!(parsed["optimize"]["minSmallFiles"], 20);
        assert_eq!(parsed["optimize"]["fileSizeThreshold"], "128MB");
        assert_eq!(parsed["expireSnapshots"]["retention"], "7d");
        assert_eq!(parsed["removeOrphanFiles"]["retention"], "7d");
        assert_eq!(parsed["excludeTables"], serde_json::json!([]));
    }

    #[test]
    fn an_external_issuer_supplies_its_own_token_endpoint() {
        assert_eq!(
            token_url(Some("https://login.example.com/tenant/")),
            "https://login.example.com/tenant/protocol/openid-connect/token"
        );
    }

    #[test]
    fn the_contracts_token_endpoint_wins_over_the_issuer() {
        let cm = ConfigMap {
            data: Some(BTreeMap::from([
                (
                    "issuerUrl".to_string(),
                    "https://login.microsoftonline.com/tenant/v2.0".to_string(),
                ),
                ("provider".to_string(), "entra".to_string()),
                (
                    "tokenEndpoint".to_string(),
                    "https://login.microsoftonline.com/tenant/oauth2/v2.0/token".to_string(),
                ),
            ])),
            ..ConfigMap::default()
        };
        assert_eq!(
            token_endpoint(Some(&cm)),
            "https://login.microsoftonline.com/tenant/oauth2/v2.0/token"
        );
    }

    #[test]
    fn a_condition_patch_keeps_the_access_sync_conditions() {
        let existing = vec![
            Condition {
                type_: "CatalogReady".into(),
                status: "True".into(),
                reason: None,
                message: None,
                last_transition_time: None,
                observed_generation: None,
            },
            Condition {
                type_: "GrantsReady".into(),
                status: "True".into(),
                reason: None,
                message: None,
                last_transition_time: None,
                observed_generation: None,
            },
        ];
        let next = Condition {
            type_: "MaintenanceReady".into(),
            status: "True".into(),
            reason: Some("Scheduled".into()),
            message: None,
            last_transition_time: None,
            observed_generation: Some(3),
        };
        let merged = merge_condition(&existing, next.clone());
        assert_eq!(
            merged
                .iter()
                .filter(|c| c.type_ == "MaintenanceReady")
                .count(),
            1
        );
        assert!(merged.iter().any(|c| c.type_ == "CatalogReady"));
        assert!(merged.iter().any(|c| c.type_ == "GrantsReady"));
        assert_eq!(merged.last(), Some(&next));
    }

    #[test]
    fn an_external_contract_uses_its_issuer_and_platform_mode_the_keycloak_service() {
        let platform = ConfigMap {
            data: Some(BTreeMap::from([(
                "issuerUrl".to_string(),
                "https://id.example.com/realms/stardelt".to_string(),
            )])),
            ..ConfigMap::default()
        };
        assert_eq!(
            token_endpoint(Some(&platform)),
            "http://keycloak:8080/realms/stardelt/protocol/openid-connect/token"
        );
        let external = ConfigMap {
            data: Some(BTreeMap::from([
                (
                    "issuerUrl".to_string(),
                    "https://login.example.com/tenant".to_string(),
                ),
                ("provider".to_string(), "entra".to_string()),
            ])),
            ..ConfigMap::default()
        };
        assert_eq!(
            token_endpoint(Some(&external)),
            "https://login.example.com/tenant/protocol/openid-connect/token"
        );
    }

    #[test]
    fn the_summary_line_is_read_from_the_end() {
        let log = "{\"table\":\"silver.trips\",\"smallFiles\":14,\"optimized\":true,\"seconds\":2.1,\"error\":null}\n\
                   {\"table\":\"silver.zones\",\"smallFiles\":2,\"optimized\":false,\"seconds\":0.4,\"error\":\"boom\"}\n\
                   {\"catalog\":\"mobility\",\"tablesDone\":1,\"tablesFailed\":1}\n";
        assert_eq!(parse_summary(log), Some((1, 1)));
    }

    #[test]
    fn a_log_without_a_summary_line_has_no_counts() {
        assert_eq!(
            parse_summary("{\"table\":\"silver.trips\"}\nWARNING: slow query\n"),
            None
        );
        assert_eq!(parse_summary(""), None);
    }

    #[test]
    fn the_newest_summary_wins_when_a_log_repeats_one() {
        let log = "{\"catalog\":\"a\",\"tablesDone\":1,\"tablesFailed\":0}\n\
                   {\"catalog\":\"a\",\"tablesDone\":4,\"tablesFailed\":2}\n";
        assert_eq!(parse_summary(log), Some((4, 2)));
    }

    #[test]
    fn the_status_serializes_camel_case_maintenance() {
        let status = CatalogDomainStatus {
            maintenance: Some(MaintenanceStatus {
                last_run: Some("2026-11-11T02:44:12Z".to_string()),
                last_result: Some("Succeeded".to_string()),
                tables_done: Some(3),
                tables_failed: Some(0),
            }),
            ..CatalogDomainStatus::default()
        };
        let value = serde_json::to_value(&status).expect("serializes");
        assert_eq!(value["maintenance"]["lastRun"], "2026-11-11T02:44:12Z");
        assert_eq!(value["maintenance"]["lastResult"], "Succeeded");
        assert_eq!(value["maintenance"]["tablesDone"], 3);
        assert_eq!(
            serde_json::to_value(MaintenanceStatus::default())
                .expect("serializes")
                .get("lastRun"),
            None,
            "an absent result is left out, not sent as null"
        );
    }

    fn job_with(status: k8s_openapi::api::batch::v1::JobStatus) -> Job {
        Job {
            status: Some(status),
            ..Job::default()
        }
    }

    #[test]
    fn a_failed_job_counts_as_finished() {
        let at: k8s_openapi::jiff::Timestamp = "2026-11-10T07:23:52Z".parse().expect("a timestamp");
        let job = job_with(k8s_openapi::api::batch::v1::JobStatus {
            failed: Some(1),
            completion_time: None,
            conditions: Some(vec![k8s_openapi::api::batch::v1::JobCondition {
                type_: "Failed".to_string(),
                status: "True".to_string(),
                last_transition_time: Some(Time(at)),
                ..Default::default()
            }]),
            ..Default::default()
        });
        assert_eq!(finished_at(&job).as_deref(), Some("2026-11-10T07:23:52Z"));
    }

    #[test]
    fn a_completed_job_uses_its_completion_time() {
        let at: k8s_openapi::jiff::Timestamp = "2026-11-11T02:44:12Z".parse().expect("a timestamp");
        let job = job_with(k8s_openapi::api::batch::v1::JobStatus {
            succeeded: Some(1),
            completion_time: Some(Time(at)),
            ..Default::default()
        });
        assert_eq!(finished_at(&job).as_deref(), Some("2026-11-11T02:44:12Z"));
    }

    #[test]
    fn a_running_job_is_not_finished() {
        let job = job_with(k8s_openapi::api::batch::v1::JobStatus {
            active: Some(1),
            ..Default::default()
        });
        assert_eq!(finished_at(&job), None);
    }
}
