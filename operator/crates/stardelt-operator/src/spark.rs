//! The Spark runtime identities and guards every Spark workload needs, whichever install path
//! started it: the token-less executor, the batch, stream and `SparkCluster` drivers, their
//! Roles and Bindings, the executor/config-map admission policies and the ConfigMap janitor.
//! Pure builders; they mirror the platform manifests object for object (D44).
//!
//! The shared `spark-connect` server itself is gone (stardelt/stardelt#1829): a group's
//! `SparkCluster` is the Connect server now, and `spark_cluster.rs` builds it.

use std::collections::BTreeMap;

use k8s_openapi::api::{
    admissionregistration::v1::{
        MatchCondition, MatchResources, NamedRuleWithOperations, ValidatingAdmissionPolicy,
        ValidatingAdmissionPolicyBinding, ValidatingAdmissionPolicyBindingSpec,
        ValidatingAdmissionPolicySpec, Validation,
    },
    batch::v1::{CronJob, CronJobSpec, JobSpec, JobTemplateSpec},
    core::v1::{
        Capabilities, ConfigMap, ConfigMapVolumeSource, Container, EnvVar, EnvVarSource,
        ObjectFieldSelector, PodSecurityContext, PodSpec, PodTemplateSpec, ResourceRequirements,
        SeccompProfile, SecurityContext, Service, ServiceAccount, ServicePort, ServiceSpec, Volume,
        VolumeMount,
    },
    rbac::v1::{PolicyRule, Role, RoleBinding, RoleRef, Subject},
};
use k8s_openapi::apimachinery::pkg::{
    api::resource::Quantity, apis::meta::v1::LabelSelector, util::intstr::IntOrString,
};
use kube::api::ObjectMeta;

/// The label on every object one `SparkCluster` writes (`spark_cluster.rs::labels`): the
/// cluster's name. The controller maps a `SparkConnect` back to its cluster through it
/// (stardelt/stardelt#3083 slice 5), because a cross-namespace owner reference is rejected.
pub const SPARK_CLUSTER_LABEL: &str = "stardelt.io/spark-cluster";

/// The platform namespace the cluster lives in, on every object the cluster writes next to
/// [`SPARK_CLUSTER_LABEL`]. The `SparkConnect` itself lives in the compute namespace, so the
/// label — not the object's namespace — names the `SparkCluster` (slice 5).
pub const SPARK_CLUSTER_NAMESPACE_LABEL: &str = "stardelt.io/spark-cluster-namespace";

/// The platform alias Service `spc-<name>-server` carries `stardelt.io/spark-alias=<name>`
/// (slice 5): the upgrade from a 0.0.6 cluster is detected by its absence on that Service.
pub const SPARK_ALIAS_LABEL: &str = "stardelt.io/spark-alias";

/// The label on the compute-namespace `SparkApplication` a `StreamApp` writes
/// (`stream_app.rs::spark_application`): the stream's name. The controller maps the
/// application back to its `StreamApp` through it (stardelt/stardelt#3084), because a
/// cross-namespace owner reference is rejected.
pub const STREAM_APP_LABEL: &str = "stardelt.io/stream";

/// The platform namespace the stream lives in, on the compute-namespace `SparkApplication`
/// next to [`STREAM_APP_LABEL`]. The application itself lives in the compute namespace,
/// so the label — not the object's namespace — names the `StreamApp` (#3084).
pub const STREAM_APP_NAMESPACE_LABEL: &str = "stardelt.io/stream-namespace";

/// The ServiceAccount a batch `SparkApplication`'s driver runs as (platform#1208). Never the
/// Connect executor's `spark-executor`: that one mounts no token and cannot create pods.
pub const BATCH_DRIVER: &str = "spark-batch-driver";

/// The StreamApp driver's identity (platform#1210 option B). Only stardelt's own
/// `stream_job.py` runs in it, which is what makes the `sp-pipeline-*` Secret read on its
/// executors safe; the shared Connect driver keeps the narrower rule.
pub const STREAM_DRIVER: &str = "spark-stream-driver";

/// The ConfigMap janitor (platform#1173 option A, operator twin of platform#1258): every Spark
/// Connect session leaves its `spark-exec-<16 hex>-conf-map` behind, and the driver's Role may
/// not collect them (`config_map_guard_policy`). This CronJob deletes them with its own identity.
pub const CONFMAP_JANITOR: &str = "spark-confmap-janitor";

/// The janitor script, byte for byte from stardelt-platform's
/// `scripts/spark-confmap-janitor.sh`.
pub const CONFMAP_JANITOR_SCRIPT: &str = include_str!("spark_confmap_janitor.sh");

/// The kubectl image the platform manifest runs the janitor in.
pub const CONFMAP_JANITOR_IMAGE: &str = "alpine/k8s:1.37.1";

/// Executors run user code and never call the Kubernetes API (platform#1096): no Role is
/// bound to this ServiceAccount and its token is not mounted.
pub const EXECUTOR: &str = "spark-executor";

/// The digest-pinned Spark image every pod in this repo runs (the Connect server and a
/// `StreamApp`'s driver/executors share it, D42).
pub fn image() -> String {
    golden().image
}

/// The Spark image a `StreamApp`'s driver and executors run (D42). One file, like the golden
/// values of the Helm components do (`values.rs`), so `scripts/check-operator-pins.sh` can
/// compare it with the runtime catalogue the platform installs.
#[derive(serde::Deserialize)]
struct Golden {
    image: String,
}

fn golden() -> Golden {
    serde_yaml::from_str(include_str!("../values/spark.yaml"))
        .expect("values/spark.yaml is not valid YAML")
}

fn part_of() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )])
}

/// The metadata of an object that belongs to the platform but is not itself a selector target:
/// `app.kubernetes.io/part-of: stardelt` only, the same shape as
/// `stardelt-platform/manifests/spark-batch-rbac.yaml` and `airflow::meta()` (D44,
/// stardelt-operator#687: the batch driver is not the Connect Deployment, and a name label no
/// selector reads is a difference the two install paths do not need).
fn meta_part_of_only(name: &str, namespace: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.into()),
        namespace: Some(namespace.into()),
        labels: Some(part_of()),
        ..ObjectMeta::default()
    }
}

/// The identity the executor pods run as: no Role is bound to it and the token is not mounted,
/// so user code inside an executor holds no Kubernetes API identity.
pub fn executor_service_account(namespace: &str) -> ServiceAccount {
    let mut labels = BTreeMap::new();
    labels.insert("app.kubernetes.io/name".to_string(), EXECUTOR.to_string());
    labels.insert(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    );
    ServiceAccount {
        metadata: ObjectMeta {
            name: Some(EXECUTOR.into()),
            namespace: Some(namespace.into()),
            labels: Some(labels),
            ..ObjectMeta::default()
        },
        automount_service_account_token: Some(false),
        ..ServiceAccount::default()
    }
}

/// The namespace every Spark driver and executor of a platform runs in (#1112): the
/// platform namespace's name plus `-compute` (`stardelt` -> `stardelt-compute`). A driver's
/// Role is bound here, so it can never reach a platform pod.
pub fn compute_namespace(platform: &str) -> String {
    format!("{platform}-compute")
}

/// [`compute_namespace`] as an object: the platform namespace's `restricted` Pod Security
/// floor (`prerequisites::platform_namespace`) plus `stardelt.io/compute-for: <platform>`,
/// which names the platform it serves. Mirrors `platform/manifests/spark-compute-namespace.yaml` (D44).
pub fn compute_namespace_object(platform: &str) -> k8s_openapi::api::core::v1::Namespace {
    let mut ns = crate::prerequisites::platform_namespace(&compute_namespace(platform));
    ns.metadata
        .labels
        .get_or_insert_with(BTreeMap::new)
        .insert("stardelt.io/compute-for".to_string(), platform.to_string());
    ns
}

/// The platform alias of one `SparkCluster`'s Connect server (stardelt/stardelt#3083 slice 5):
/// Service `spc-<name>-server` in the platform namespace, type `ExternalName`, pointing at the
/// server the Spark operator creates in the compute namespace. `sc://spc-<name>-server:15002`,
/// `SPARK_REMOTE` and the front's upstream keep resolving through it, so Nova, the CLI and the
/// kernels see no change when the server moves. Pure builder; the reconcile owns it with the
/// cluster (same namespace, so the owner reference is allowed).
pub fn connect_alias_service(name: &str, platform: &str, compute: &str) -> Service {
    Service {
        metadata: ObjectMeta {
            name: Some(format!("spc-{name}-server")),
            namespace: Some(platform.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "app.kubernetes.io/managed-by".to_string(),
                    crate::objects::FIELD_MANAGER.to_string(),
                ),
                (SPARK_CLUSTER_LABEL.to_string(), name.to_string()),
                (
                    SPARK_CLUSTER_NAMESPACE_LABEL.to_string(),
                    platform.to_string(),
                ),
                (SPARK_ALIAS_LABEL.to_string(), name.to_string()),
            ])),
            ..ObjectMeta::default()
        },
        spec: Some(ServiceSpec {
            type_: Some("ExternalName".into()),
            external_name: Some(format!("spc-{name}-server.{compute}.svc.cluster.local")),
            ports: Some(vec![ServicePort {
                name: Some("connect".into()),
                port: crate::spark_auth::PORT,
                target_port: Some(IntOrString::Int(crate::spark_auth::PORT)),
                protocol: Some("TCP".into()),
                ..ServicePort::default()
            }]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

/// Pods and one ConfigMap per session; no Services, no PVCs, and no `update` or
/// `deletecollection` on ConfigMaps (platform#1121, #1096 slice 3): a client's code runs
/// in the driver, and those verbs would rewrite or remove another workload's ConfigMap.
/// The two verbs that remain are bounded to `spark-*-conf-map` by `config_map_guard_policy`.
///
/// The same rules serve the batch driver ([`batch_driver_role`]): a `SparkApplication`'s
/// driver creates executor pods and turns its state into a ConfigMap too.
fn pod_and_config_map_rules() -> Vec<PolicyRule> {
    vec![
        PolicyRule {
            api_groups: Some(vec!["".into()]),
            resources: Some(vec!["pods".into()]),
            verbs: vec![
                "get".into(),
                "list".into(),
                "watch".into(),
                "create".into(),
                "delete".into(),
                "deletecollection".into(),
            ],
            ..PolicyRule::default()
        },
        PolicyRule {
            api_groups: Some(vec!["".into()]),
            resources: Some(vec!["configmaps".into()]),
            verbs: vec![
                "get".into(),
                "list".into(),
                "create".into(),
                "delete".into(),
            ],
            ..PolicyRule::default()
        },
    ]
}

/// The identity a batch `SparkApplication`'s driver runs as (platform#1208). It keeps the default
/// `automountServiceAccountToken`: unlike [`executor_service_account`], the driver creates pods.
pub fn batch_driver_service_account(namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta_part_of_only(BATCH_DRIVER, namespace),
        ..ServiceAccount::default()
    }
}

/// The batch driver's Role: the Connect driver's rules, not a copy, so the two cannot drift.
pub fn batch_driver_role(namespace: &str) -> Role {
    Role {
        metadata: meta_part_of_only(BATCH_DRIVER, namespace),
        rules: Some(pod_and_config_map_rules()),
    }
}

pub fn batch_driver_role_binding(namespace: &str) -> RoleBinding {
    RoleBinding {
        metadata: meta_part_of_only(BATCH_DRIVER, namespace),
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: BATCH_DRIVER.into(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "Role".into(),
            name: BATCH_DRIVER.into(),
        },
    }
}

/// The ServiceAccount a `SparkCluster`'s driver runs as (operator#773). Its own, because the
/// executor's `spark-executor` mounts no token and has no Role; the batch and stream drivers
/// are separate identities for the same reason (platform#1208, #1210).
pub const CLUSTER_DRIVER: &str = "spark-cluster-driver";

pub fn cluster_driver_service_account(namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta_part_of_only(CLUSTER_DRIVER, namespace),
        ..ServiceAccount::default()
    }
}

/// The SparkCluster driver's Role: the Connect driver's rules, not a copy, so the drivers
/// cannot drift.
pub fn cluster_driver_role(namespace: &str) -> Role {
    Role {
        metadata: meta_part_of_only(CLUSTER_DRIVER, namespace),
        rules: Some(pod_and_config_map_rules()),
    }
}

pub fn cluster_driver_role_binding(namespace: &str) -> RoleBinding {
    RoleBinding {
        metadata: meta_part_of_only(CLUSTER_DRIVER, namespace),
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: CLUSTER_DRIVER.into(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "Role".into(),
            name: CLUSTER_DRIVER.into(),
        },
    }
}

/// The driver identity of a cluster owned by `group` (#493): a group's cluster runs the
/// group's own code, so its driver has its own ServiceAccount. The shared [`CLUSTER_DRIVER`]
/// stays for a cluster owned by a person.
pub fn cluster_driver_for(group: &str) -> String {
    format!("{CLUSTER_DRIVER}-{group}")
}

/// Whether `group` can be part of the driver ServiceAccount name
/// `spark-cluster-driver-<group>` (#1100, #1111). The group schema admits upper case, `_` and a
/// trailing `.` or `-`; a ServiceAccount name is an RFC 1123 subdomain: lower-case
/// alphanumerics, `-` and `.`, each dot-separated label starting and ending with an
/// alphanumeric, at most 253 characters. The API server applies no per-label length limit
/// (`spark-cluster-driver-` plus a 64-character group is 85 characters and accepted), so this
/// predicate has none either (#1111 review).
pub fn cluster_driver_name_ok(group: &str) -> bool {
    let name = cluster_driver_for(group);
    !name.is_empty()
        && name.len() <= 253
        && name.split('.').all(|label| {
            !label.is_empty()
                && label.as_bytes()[0].is_ascii_alphanumeric()
                && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

pub fn group_cluster_driver_service_account(namespace: &str, group: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta_part_of_only(&cluster_driver_for(group), namespace),
        ..ServiceAccount::default()
    }
}

/// The group driver's RoleBinding: the shared driver's Role, so the two cannot drift.
pub fn group_cluster_driver_role_binding(namespace: &str, group: &str) -> RoleBinding {
    let name = cluster_driver_for(group);
    RoleBinding {
        metadata: meta_part_of_only(&name, namespace),
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: name.clone(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "Role".into(),
            name: CLUSTER_DRIVER.into(),
        },
    }
}

/// The identity a `StreamApp`'s driver runs as (platform#1210 option B): its own, so the
/// admission policies can tell stardelt's `stream_job.py` apart from user code in the shared
/// Connect driver. It keeps the default `automountServiceAccountToken`: the driver creates pods.
pub fn stream_driver_service_account(namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta_part_of_only(STREAM_DRIVER, namespace),
        ..ServiceAccount::default()
    }
}

/// The stream driver's Role: the same rules as the batch driver's ([`pod_and_config_map_rules`]).
pub fn stream_driver_role(namespace: &str) -> Role {
    Role {
        metadata: meta_part_of_only(STREAM_DRIVER, namespace),
        rules: Some(pod_and_config_map_rules()),
    }
}

pub fn stream_driver_role_binding(namespace: &str) -> RoleBinding {
    RoleBinding {
        metadata: meta_part_of_only(STREAM_DRIVER, namespace),
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: STREAM_DRIVER.into(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "Role".into(),
            name: STREAM_DRIVER.into(),
        },
    }
}

/// The janitor's identity. It keeps the default `automountServiceAccountToken`: the pod calls
/// the Kubernetes API and holds `delete` on ConfigMaps by name only.
pub fn confmap_janitor_service_account(namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta_part_of_only(CONFMAP_JANITOR, namespace),
        automount_service_account_token: Some(true),
        ..ServiceAccount::default()
    }
}

/// Get, list and delete ConfigMaps — no `create`, no `update`, and no `deletecollection`
/// (platform#1121): a collection delete would take every ConfigMap in the namespace, and this
/// identity exists to remove one shape of them. It also gets and lists pods, so the script can
/// keep every ConfigMap a pod mounts (platform#1585).
pub fn confmap_janitor_role(namespace: &str) -> Role {
    Role {
        metadata: meta_part_of_only(CONFMAP_JANITOR, namespace),
        rules: Some(vec![
            PolicyRule {
                api_groups: Some(vec!["".into()]),
                resources: Some(vec!["configmaps".into()]),
                verbs: vec!["get".into(), "list".into(), "delete".into()],
                ..PolicyRule::default()
            },
            PolicyRule {
                // The script skips every ConfigMap a pod mounts; listing pods is read-only.
                // Never add `delete` here: the janitor deletes ConfigMaps, not pods.
                api_groups: Some(vec!["".into()]),
                resources: Some(vec!["pods".into()]),
                verbs: vec!["get".into(), "list".into()],
                ..PolicyRule::default()
            },
        ]),
    }
}

pub fn confmap_janitor_role_binding(namespace: &str) -> RoleBinding {
    RoleBinding {
        metadata: meta_part_of_only(CONFMAP_JANITOR, namespace),
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: CONFMAP_JANITOR.into(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "Role".into(),
            name: CONFMAP_JANITOR.into(),
        },
    }
}

/// The script the CronJob mounts (key `spark-confmap-janitor.sh`, the platform's
/// `--from-file=spark-confmap-janitor.sh=`).
pub fn confmap_janitor_config_map(namespace: &str) -> ConfigMap {
    ConfigMap {
        metadata: meta_part_of_only(CONFMAP_JANITOR, namespace),
        data: Some(BTreeMap::from([(
            "spark-confmap-janitor.sh".to_string(),
            CONFMAP_JANITOR_SCRIPT.to_string(),
        )])),
        ..ConfigMap::default()
    }
}

/// Every 15 minutes, one run at a time, under the restricted profile: the image is the
/// platform's kubectl base and the script deletes only maps older than an hour.
pub fn confmap_janitor_cron_job(namespace: &str) -> CronJob {
    let mut labels = part_of();
    labels.insert(
        "app.kubernetes.io/name".to_string(),
        CONFMAP_JANITOR.to_string(),
    );
    let container = Container {
        name: "janitor".to_string(),
        image: Some(CONFMAP_JANITOR_IMAGE.to_string()),
        command: Some(vec![
            "bash".to_string(),
            "/opt/scripts/spark-confmap-janitor.sh".to_string(),
        ]),
        env: Some(vec![
            EnvVar {
                name: "NAMESPACE".into(),
                value_from: Some(EnvVarSource {
                    field_ref: Some(ObjectFieldSelector {
                        field_path: "metadata.namespace".into(),
                        ..ObjectFieldSelector::default()
                    }),
                    ..EnvVarSource::default()
                }),
                ..EnvVar::default()
            },
            EnvVar {
                name: "HOME".into(),
                value: Some("/tmp".into()),
                ..EnvVar::default()
            },
        ]),
        resources: Some(ResourceRequirements {
            requests: Some(BTreeMap::from([
                ("cpu".to_string(), Quantity("50m".into())),
                ("memory".to_string(), Quantity("64Mi".into())),
            ])),
            limits: Some(BTreeMap::from([
                ("cpu".to_string(), Quantity("500m".into())),
                ("memory".to_string(), Quantity("256Mi".into())),
            ])),
            ..ResourceRequirements::default()
        }),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".into()]),
                ..Capabilities::default()
            }),
            ..SecurityContext::default()
        }),
        volume_mounts: Some(vec![VolumeMount {
            name: "janitor-script".into(),
            mount_path: "/opt/scripts".into(),
            read_only: Some(true),
            ..VolumeMount::default()
        }]),
        ..Container::default()
    };

    CronJob {
        metadata: ObjectMeta {
            name: Some(CONFMAP_JANITOR.into()),
            namespace: Some(namespace.into()),
            labels: Some(labels.clone()),
            ..ObjectMeta::default()
        },
        spec: CronJobSpec {
            schedule: "*/15 * * * *".to_string(),
            concurrency_policy: Some("Forbid".to_string()),
            successful_jobs_history_limit: Some(1),
            failed_jobs_history_limit: Some(3),
            job_template: JobTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(labels.clone()),
                    ..ObjectMeta::default()
                }),
                spec: Some(JobSpec {
                    backoff_limit: Some(1),
                    template: PodTemplateSpec {
                        metadata: Some(ObjectMeta {
                            labels: Some(labels),
                            ..ObjectMeta::default()
                        }),
                        spec: Some(PodSpec {
                            restart_policy: Some("Never".into()),
                            service_account_name: Some(CONFMAP_JANITOR.into()),
                            security_context: Some(PodSecurityContext {
                                run_as_non_root: Some(true),
                                run_as_user: Some(65534),
                                seccomp_profile: Some(SeccompProfile {
                                    type_: "RuntimeDefault".into(),
                                    ..SeccompProfile::default()
                                }),
                                ..PodSecurityContext::default()
                            }),
                            containers: vec![container],
                            volumes: Some(vec![Volume {
                                name: "janitor-script".into(),
                                config_map: Some(ConfigMapVolumeSource {
                                    name: CONFMAP_JANITOR.into(),
                                    default_mode: Some(0o555),
                                    ..ConfigMapVolumeSource::default()
                                }),
                                ..Volume::default()
                            }]),
                            ..PodSpec::default()
                        }),
                    },
                    ..JobSpec::default()
                }),
            },
            ..CronJobSpec::default()
        },
        status: None,
    }
}

/// Cluster-scoped policy name for StreamApp executor pods.
pub const STREAM_POD_GUARD: &str = "spark-stream-executor-pods";

/// The batch path's pod guard (platform#1296 family, D44): a `SparkApplication`'s driver runs the
/// pipeline's Spark code, so its executor pods may read only `stardelt-s3-creds`.
pub const BATCH_POD_GUARD: &str = "spark-batch-executor-pods";
/// The batch path's ConfigMap guard: one `spark-exec-<hash>-conf-map` per application, nothing else.
pub const BATCH_CONFIG_MAP_GUARD: &str = "spark-batch-configmaps";
/// The SparkCluster driver's pod guard: the batch policy's shape, keyed to `CLUSTER_DRIVER`
/// (operator#773). Its own identity, so the shared Connect server's rule does not widen.
pub const CLUSTER_POD_GUARD: &str = "spark-cluster-executor-pods";
/// One `spark-exec-<hash>-conf-map` per session, nothing else (operator#773).
pub const CLUSTER_CONFIG_MAP_GUARD: &str = "spark-cluster-configmaps";
/// The stream path's ConfigMap guard: one `spark-exec-<hash>-conf-map` per application, nothing else.
pub const STREAM_CONFIG_MAP_GUARD: &str = "spark-stream-configmaps";

fn validation(expression: &str, message: &str) -> Validation {
    Validation {
        expression: expression.into(),
        message: Some(message.into()),
        ..Validation::default()
    }
}

fn rule(resources: &[&str], operations: &[&str]) -> NamedRuleWithOperations {
    NamedRuleWithOperations {
        api_groups: Some(vec![String::new()]),
        api_versions: Some(vec!["v1".into()]),
        operations: Some(operations.iter().map(|s| (*s).into()).collect()),
        resources: Some(resources.iter().map(|s| (*s).into()).collect()),
        ..NamedRuleWithOperations::default()
    }
}

/// What a pod created by the StreamApp driver may be (platform#1210 option B): the Connect
/// policy's allow-list, except that the identity is [`STREAM_DRIVER`] and an executor may read
/// the stream's own `sp-pipeline-<group>` catalog Secret — its Iceberg client refreshes the
/// token there. Only stardelt's `stream_job.py` runs as that identity, which is what keeps the
/// wider rule safe; the shared Connect driver keeps [`pod_guard_policy`]'s narrow one.
pub fn stream_pod_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(STREAM_POD_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![
                    rule(&["pods"], &["CREATE"]),
                    rule(&["pods/ephemeralcontainers"], &["UPDATE"]),
                ]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-stream-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-stream-driver'".into(),
            }]),
            validations: Some(vec![
                validation("object.spec.serviceAccountName == 'spark-executor'", "a pod created by the Spark Connect driver must run as ServiceAccount spark-executor"),
                validation("!has(object.spec.hostNetwork) || object.spec.hostNetwork == false", "the Spark Connect driver may not create a host-network pod"),
                validation("!has(object.spec.hostPID) || object.spec.hostPID == false", "the Spark Connect driver may not create a host-PID pod"),
                validation("!has(object.spec.hostIPC) || object.spec.hostIPC == false", "the Spark Connect driver may not create a host-IPC pod"),
                validation("!has(object.spec.initContainers) || object.spec.initContainers.size() == 0", "the Spark Connect driver may not create a pod with init containers"),
                validation("!has(object.spec.ephemeralContainers) || object.spec.ephemeralContainers.size() == 0", "the Spark Connect driver may not add an ephemeral container"),
                validation("object.spec.containers.all(c, c.image.startsWith('ghcr.io/stardelt/spark:'))", "every container a Spark Connect driver creates must use the stardelt Spark image"),
                validation("object.spec.containers.all(c, !has(c.securityContext) || !has(c.securityContext.privileged) || c.securityContext.privileged != true)", "the Spark Connect driver may not create a privileged container"),
                validation("object.spec.containers.all(c, !has(c.ports) || c.ports.all(p, !has(p.hostPort) || p.hostPort == 0))", "the Spark Connect driver may not bind a host port"),
                validation("!has(object.spec.volumes) || object.spec.volumes.all(v, has(v.configMap) || has(v.emptyDir))", "executor pods may mount only configMap and emptyDir volumes (no secret, hostPath, PVC, projected or csi volume)"),
                validation("object.spec.containers.all(c, !has(c.env) || c.env.all(e, !has(e.valueFrom) || !has(e.valueFrom.secretKeyRef) || e.valueFrom.secretKeyRef.name == 'stardelt-s3-creds' || e.valueFrom.secretKeyRef.name.startsWith('sp-pipeline-')))", "a StreamApp executor may read only Secret stardelt-s3-creds and sp-pipeline-* (secretKeyRef)"),
                validation("object.spec.containers.all(c, !has(c.envFrom) || c.envFrom.all(e, !has(e.secretRef) || e.secretRef.name == 'stardelt-s3-creds' || e.secretRef.name.startsWith('sp-pipeline-')))", "a StreamApp executor may read only Secret stardelt-s3-creds and sp-pipeline-* (envFrom)"),
            ]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The stream policy's binding, per namespace like [`pod_guard_binding`].
pub fn stream_pod_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{STREAM_POD_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: STREAM_POD_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

/// What a pod created by the batch driver may be (platform#1296, D44): [`pod_guard_policy`]'s
/// allow-list, except that the identity is [`BATCH_DRIVER`]. A `SparkApplication`'s driver runs
/// the pipeline's Spark code, so the batch identity gets no `sp-pipeline-*` arm: that Secret
/// belongs to a platform-authored stream job, not to a user's batch code.
pub fn batch_pod_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(BATCH_POD_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![
                    rule(&["pods"], &["CREATE"]),
                    rule(&["pods/ephemeralcontainers"], &["UPDATE"]),
                ]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-batch-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-batch-driver'".into(),
            }]),
            validations: Some(vec![
                validation("object.spec.serviceAccountName == 'spark-executor'", "a pod created by the Spark Connect driver must run as ServiceAccount spark-executor"),
                validation("!has(object.spec.hostNetwork) || object.spec.hostNetwork == false", "the Spark Connect driver may not create a host-network pod"),
                validation("!has(object.spec.hostPID) || object.spec.hostPID == false", "the Spark Connect driver may not create a host-PID pod"),
                validation("!has(object.spec.hostIPC) || object.spec.hostIPC == false", "the Spark Connect driver may not create a host-IPC pod"),
                validation("!has(object.spec.initContainers) || object.spec.initContainers.size() == 0", "the Spark Connect driver may not create a pod with init containers"),
                validation("!has(object.spec.ephemeralContainers) || object.spec.ephemeralContainers.size() == 0", "the Spark Connect driver may not add an ephemeral container"),
                validation("object.spec.containers.all(c, c.image.startsWith('ghcr.io/stardelt/spark:'))", "every container a Spark Connect driver creates must use the stardelt Spark image"),
                validation("object.spec.containers.all(c, !has(c.securityContext) || !has(c.securityContext.privileged) || c.securityContext.privileged != true)", "the Spark Connect driver may not create a privileged container"),
                validation("object.spec.containers.all(c, !has(c.ports) || c.ports.all(p, !has(p.hostPort) || p.hostPort == 0))", "the Spark Connect driver may not bind a host port"),
                validation("!has(object.spec.volumes) || object.spec.volumes.all(v, has(v.configMap) || has(v.emptyDir))", "executor pods may mount only configMap and emptyDir volumes (no secret, hostPath, PVC, projected or csi volume)"),
                validation("object.spec.containers.all(c, !has(c.env) || c.env.all(e, !has(e.valueFrom) || !has(e.valueFrom.secretKeyRef) || e.valueFrom.secretKeyRef.name == 'stardelt-s3-creds'))", "executor pods may read only Secret stardelt-s3-creds (secretKeyRef)"),
                validation("object.spec.containers.all(c, !has(c.envFrom) || c.envFrom.all(e, !has(e.secretRef) || e.secretRef.name == 'stardelt-s3-creds'))", "executor pods may read only Secret stardelt-s3-creds (envFrom)"),
            ]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The batch policy's binding, per namespace like [`pod_guard_binding`].
pub fn batch_pod_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{BATCH_POD_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: BATCH_POD_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

/// What ConfigMaps the batch driver may create or delete: the batch driver runs the pipeline's
/// Spark code, so without the name filter it could delete `trino-catalog` or `keycloak-realm`.
pub fn batch_config_map_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(BATCH_CONFIG_MAP_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![rule(&["configmaps"], &["CREATE", "DELETE"])]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-batch-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-batch-driver'".into(),
            }]),
            validations: Some(vec![validation(
                "request.name.startsWith('spark-') && request.name.endsWith('-conf-map')",
                "the Spark Connect driver may create or delete only its own spark-*-conf-map ConfigMaps",
            )]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The batch ConfigMap policy's binding, per namespace like [`config_map_guard_binding`].
pub fn batch_config_map_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{BATCH_CONFIG_MAP_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: BATCH_CONFIG_MAP_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

/// What a pod created by a `SparkCluster` driver may be (operator#773): the batch policy's shape,
/// keyed to [`CLUSTER_DRIVER`]. A per-group cluster reads the catalog through the driver's
/// projected token and vended table credentials, so — unlike the batch path until #494 — its
/// executors may read no Secret at all (#75, stardelt/stardelt#1829).
pub fn cluster_pod_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(CLUSTER_POD_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![
                    rule(&["pods"], &["CREATE"]),
                    rule(&["pods/ephemeralcontainers"], &["UPDATE"]),
                ]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-cluster-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-cluster-driver' || request.userInfo.username.startsWith('system:serviceaccount:' + request.namespace + ':spark-cluster-driver-')".into(),
            }]),
            validations: Some(vec![
                validation("object.spec.serviceAccountName == 'spark-executor'", "a pod created by the Spark Connect driver must run as ServiceAccount spark-executor"),
                validation("!has(object.spec.hostNetwork) || object.spec.hostNetwork == false", "the Spark Connect driver may not create a host-network pod"),
                validation("!has(object.spec.hostPID) || object.spec.hostPID == false", "the Spark Connect driver may not create a host-PID pod"),
                validation("!has(object.spec.hostIPC) || object.spec.hostIPC == false", "the Spark Connect driver may not create a host-IPC pod"),
                validation("!has(object.spec.initContainers) || object.spec.initContainers.size() == 0", "the Spark Connect driver may not create a pod with init containers"),
                validation("!has(object.spec.ephemeralContainers) || object.spec.ephemeralContainers.size() == 0", "the Spark Connect driver may not add an ephemeral container"),
                validation("object.spec.containers.all(c, c.image.startsWith('ghcr.io/stardelt/spark:'))", "every container a Spark Connect driver creates must use the stardelt Spark image"),
                validation("object.spec.containers.all(c, !has(c.securityContext) || !has(c.securityContext.privileged) || c.securityContext.privileged != true)", "the Spark Connect driver may not create a privileged container"),
                validation("object.spec.containers.all(c, !has(c.ports) || c.ports.all(p, !has(p.hostPort) || p.hostPort == 0))", "the Spark Connect driver may not bind a host port"),
                validation("!has(object.spec.volumes) || object.spec.volumes.all(v, has(v.configMap) || has(v.emptyDir))", "executor pods may mount only configMap and emptyDir volumes (no secret, hostPath, PVC, projected or csi volume)"),
                validation("object.spec.containers.all(c, !has(c.env) || c.env.all(e, !has(e.valueFrom) || !has(e.valueFrom.secretKeyRef)))", "executor pods may read no Secret (secretKeyRef)"),
                validation("object.spec.containers.all(c, !has(c.envFrom) || c.envFrom.all(e, !has(e.secretRef)))", "executor pods may read no Secret (envFrom)"),
            ]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The SparkCluster policy's binding, per namespace like [`pod_guard_binding`].
pub fn cluster_pod_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{CLUSTER_POD_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: CLUSTER_POD_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

/// What ConfigMaps a SparkCluster driver may create or delete: one
/// `spark-exec-<hash>-conf-map` per session and nothing else. Without the name filter the group's
/// own code could delete `trino-catalog`, `keycloak-realm` or `airflow-config`.
pub fn cluster_config_map_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(CLUSTER_CONFIG_MAP_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![rule(&["configmaps"], &["CREATE", "DELETE"])]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-cluster-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-cluster-driver' || request.userInfo.username.startsWith('system:serviceaccount:' + request.namespace + ':spark-cluster-driver-')".into(),
            }]),
            validations: Some(vec![validation(
                "request.name.startsWith('spark-') && request.name.endsWith('-conf-map')",
                "the Spark Connect driver may create or delete only its own spark-*-conf-map ConfigMaps",
            )]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The SparkCluster ConfigMap policy's binding, per namespace like [`config_map_guard_binding`].
pub fn cluster_config_map_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{CLUSTER_CONFIG_MAP_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: CLUSTER_CONFIG_MAP_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

/// What ConfigMaps the stream driver may create or delete: one `spark-exec-<hash>-conf-map` per
/// application and nothing else. Without the name filter the StreamApp driver could delete
/// `trino-catalog` or `keycloak-realm`.
pub fn stream_config_map_guard_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: ObjectMeta {
            name: Some(STREAM_CONFIG_MAP_GUARD.into()),
            ..ObjectMeta::default()
        },
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![rule(&["configmaps"], &["CREATE", "DELETE"])]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "created-by-spark-stream-driver".into(),
                expression: "request.userInfo.username == 'system:serviceaccount:' + request.namespace + ':spark-stream-driver'".into(),
            }]),
            validations: Some(vec![validation(
                "request.name.startsWith('spark-') && request.name.endsWith('-conf-map')",
                "the StreamApp driver may create or delete only its own spark-*-conf-map ConfigMaps",
            )]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

/// The stream ConfigMap policy's binding, per namespace like [`batch_config_map_guard_binding`].
pub fn stream_config_map_guard_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: ObjectMeta {
            name: Some(format!("{STREAM_CONFIG_MAP_GUARD}-{namespace}")),
            ..ObjectMeta::default()
        },
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: STREAM_CONFIG_MAP_GUARD.into(),
            validation_actions: vec!["Deny".into()],
            match_resources: Some(MatchResources {
                namespace_selector: Some(LabelSelector {
                    match_labels: Some(BTreeMap::from([(
                        "kubernetes.io/metadata.name".to_string(),
                        namespace.to_string(),
                    )])),
                    match_expressions: None,
                }),
                ..MatchResources::default()
            }),
            ..ValidatingAdmissionPolicyBindingSpec::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_image_is_pinned_by_digest() {
        let g = golden();
        assert!(g.image.starts_with("ghcr.io/stardelt/spark:dev@sha256:"));
        assert_eq!(
            g.image.len(),
            "ghcr.io/stardelt/spark:dev@sha256:".len() + 64
        );
    }

    #[test]
    fn the_executor_service_account_mounts_no_token() {
        let sa = executor_service_account("data");
        assert_eq!(sa.metadata.name.as_deref(), Some("spark-executor"));
        assert_eq!(sa.metadata.namespace.as_deref(), Some("data"));
        assert_eq!(sa.automount_service_account_token, Some(false));
    }

    #[test]
    fn the_compute_namespace_carries_the_platform_floor_and_names_its_platform() {
        assert_eq!(compute_namespace("stardelt"), "stardelt-compute");
        let ns = compute_namespace_object("stardelt");
        assert_eq!(ns.metadata.name.as_deref(), Some("stardelt-compute"));
        let labels = ns.metadata.labels.expect("labels");
        assert_eq!(
            labels.get("stardelt.io/compute-for").map(String::as_str),
            Some("stardelt")
        );
        assert_eq!(
            labels
                .get("pod-security.kubernetes.io/enforce")
                .map(String::as_str),
            Some("restricted")
        );
        assert_eq!(
            labels.get("app.kubernetes.io/part-of").map(String::as_str),
            Some("stardelt")
        );
        assert_eq!(labels.len(), 8);
    }

    #[test]
    fn the_batch_driver_has_the_executor_rules_but_keeps_its_token() {
        let sa = batch_driver_service_account("stardelt");
        assert_eq!(sa.metadata.name.as_deref(), Some("spark-batch-driver"));
        assert_eq!(sa.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = sa.metadata.labels.as_ref().expect("labels");
        assert_eq!(
            labels.get("app.kubernetes.io/name"),
            None,
            "D44 (stardelt-operator#687): the platform twin carries no name label"
        );
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(
            sa.automount_service_account_token, None,
            "the batch driver creates pods, so it keeps the default and mounts its token"
        );
        let batch = batch_driver_role("stardelt");
        assert_eq!(batch.metadata.name.as_deref(), Some("spark-batch-driver"));
        assert_eq!(
            batch.rules,
            Some(pod_and_config_map_rules()),
            "the batch driver holds the Connect driver's rules, not a copy of them"
        );
    }

    #[test]
    fn the_batch_driver_binding_names_its_own_service_account() {
        let binding = batch_driver_role_binding("stardelt");
        assert_eq!(binding.role_ref.kind, "Role");
        assert_eq!(binding.role_ref.name, "spark-batch-driver");
        let subjects = binding.subjects.expect("subjects");
        assert_eq!(subjects.len(), 1);
        assert_eq!(subjects[0].kind, "ServiceAccount");
        assert_eq!(subjects[0].name, "spark-batch-driver");
        assert_eq!(subjects[0].namespace.as_deref(), Some("stardelt"));
    }

    #[test]
    fn the_cluster_driver_has_the_connect_rules_but_keeps_its_token() {
        let sa = cluster_driver_service_account("stardelt");
        assert_eq!(sa.metadata.name.as_deref(), Some("spark-cluster-driver"));
        assert_eq!(sa.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = sa.metadata.labels.as_ref().expect("labels");
        assert_eq!(labels.get("app.kubernetes.io/name"), None);
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(
            sa.automount_service_account_token, None,
            "the SparkCluster driver creates the executor pods, so it mounts its token"
        );
        let cluster = cluster_driver_role("stardelt");
        assert_eq!(
            cluster.metadata.name.as_deref(),
            Some("spark-cluster-driver")
        );
        assert_eq!(
            cluster.rules,
            Some(pod_and_config_map_rules()),
            "the SparkCluster driver holds the Connect driver's rules, not a copy of them"
        );
        let binding = cluster_driver_role_binding("stardelt");
        assert_eq!(
            binding.metadata.name.as_deref(),
            Some("spark-cluster-driver")
        );
        assert_eq!(binding.role_ref.kind, "Role");
        assert_eq!(binding.role_ref.name, "spark-cluster-driver");
        let subjects = binding.subjects.expect("subjects");
        assert_eq!(subjects.len(), 1);
        assert_eq!(subjects[0].kind, "ServiceAccount");
        assert_eq!(subjects[0].name, "spark-cluster-driver");
        assert_eq!(subjects[0].namespace.as_deref(), Some("stardelt"));
    }

    #[test]
    fn the_group_cluster_driver_binds_the_shared_role() {
        assert_eq!(cluster_driver_for("demo"), "spark-cluster-driver-demo");
        let sa = group_cluster_driver_service_account("stardelt", "demo");
        assert_eq!(
            sa.metadata.name.as_deref(),
            Some("spark-cluster-driver-demo")
        );
        assert_eq!(sa.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = sa.metadata.labels.as_ref().expect("labels");
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(sa.automount_service_account_token, None);
        let binding = group_cluster_driver_role_binding("stardelt", "demo");
        assert_eq!(
            binding.metadata.name.as_deref(),
            Some("spark-cluster-driver-demo")
        );
        assert_eq!(binding.role_ref.kind, "Role");
        assert_eq!(binding.role_ref.name, "spark-cluster-driver");
        let subjects = binding.subjects.expect("subjects");
        assert_eq!(subjects.len(), 1);
        assert_eq!(subjects[0].kind, "ServiceAccount");
        assert_eq!(subjects[0].name, "spark-cluster-driver-demo");
        assert_eq!(subjects[0].namespace.as_deref(), Some("stardelt"));
    }

    #[test]
    fn the_stream_policy_matches_only_the_stream_driver() {
        let policy = stream_pod_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-stream-executor-pods")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-stream-driver");
        assert!(conditions[0].expression.contains("spark-stream-driver"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        let expressions: Vec<String> = spec
            .validations
            .as_ref()
            .expect("validations")
            .iter()
            .map(|v| v.expression.clone())
            .collect();
        let secret_rules: Vec<&String> = expressions
            .iter()
            .filter(|e| e.contains("secretKeyRef") || e.contains("secretRef"))
            .collect();
        assert_eq!(secret_rules.len(), 2);
        for rule in secret_rules {
            assert!(
                rule.contains("startsWith('sp-pipeline-')"),
                "a StreamApp executor may read its own catalog Secret: {rule}"
            );
        }
    }

    #[test]
    fn the_batch_policy_matches_only_the_batch_driver() {
        let policy = batch_pod_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-batch-executor-pods")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-batch-driver");
        assert!(conditions[0].expression.contains(":spark-batch-driver'"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        assert!(!conditions[0].expression.contains(":spark-stream-driver'"));
        assert_eq!(
            batch_pod_guard_binding("data").metadata.name.as_deref(),
            Some("spark-batch-executor-pods-data")
        );
        assert_eq!(
            batch_pod_guard_binding("data").spec.policy_name,
            "spark-batch-executor-pods"
        );
    }

    #[test]
    fn the_batch_policy_does_not_allow_catalog_secrets() {
        fn expressions(policy: &ValidatingAdmissionPolicy) -> Vec<String> {
            policy
                .spec
                .as_ref()
                .expect("spec")
                .validations
                .as_ref()
                .expect("validations")
                .iter()
                .map(|v| v.expression.clone())
                .collect()
        }
        fn secret_expressions(policy: &ValidatingAdmissionPolicy) -> Vec<String> {
            expressions(policy)
                .into_iter()
                .filter(|e| e.contains("secretKeyRef") || e.contains("secretRef"))
                .collect()
        }
        let batch = expressions(&batch_pod_guard_policy());
        let batch_secrets = secret_expressions(&batch_pod_guard_policy());
        assert_eq!(batch_secrets.len(), 2);
        assert!(
            batch_secrets
                .iter()
                .all(|e| e.contains("stardelt-s3-creds")),
            "a batch driver still reads the platform key until #494: {batch_secrets:?}"
        );
        for expression in &batch {
            assert!(
                !expression.contains("startsWith('sp-pipeline-')"),
                "a batch driver must never admit a catalog Secret: {expression}"
            );
        }
    }

    #[test]
    fn the_batch_config_map_policy_matches_only_the_batch_driver() {
        let policy = batch_config_map_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-batch-configmaps")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-batch-driver");
        assert!(conditions[0].expression.contains(":spark-batch-driver'"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        assert!(!conditions[0].expression.contains(":spark-stream-driver'"));
        let validations: Vec<String> = spec
            .validations
            .as_ref()
            .expect("validations")
            .iter()
            .map(|v| v.expression.clone())
            .collect();
        assert_eq!(
            validations,
            vec![
                "request.name.startsWith('spark-') && request.name.endsWith('-conf-map')"
                    .to_string()
            ]
        );
        assert_eq!(
            batch_config_map_guard_binding("data")
                .metadata
                .name
                .as_deref(),
            Some("spark-batch-configmaps-data")
        );
        assert_eq!(
            batch_config_map_guard_binding("data").spec.policy_name,
            "spark-batch-configmaps"
        );
    }

    #[test]
    fn the_cluster_policy_matches_only_the_cluster_driver() {
        let policy = cluster_pod_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-cluster-executor-pods")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-cluster-driver");
        assert!(conditions[0].expression.contains(":spark-cluster-driver'"));
        assert!(conditions[0].expression.contains(":spark-cluster-driver-"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        assert!(!conditions[0].expression.contains(":spark-batch-driver'"));
        assert!(!conditions[0].expression.contains(":spark-stream-driver'"));
        assert_eq!(
            cluster_pod_guard_binding("data").metadata.name.as_deref(),
            Some("spark-cluster-executor-pods-data")
        );
        assert_eq!(
            cluster_pod_guard_binding("data").spec.policy_name,
            "spark-cluster-executor-pods"
        );
    }

    #[test]
    fn the_cluster_config_map_policy_matches_only_the_cluster_driver() {
        let policy = cluster_config_map_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-cluster-configmaps")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-cluster-driver");
        assert!(conditions[0].expression.contains(":spark-cluster-driver'"));
        assert!(conditions[0].expression.contains(":spark-cluster-driver-"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        assert!(!conditions[0].expression.contains(":spark-batch-driver'"));
        assert!(!conditions[0].expression.contains(":spark-stream-driver'"));
        assert_eq!(
            cluster_config_map_guard_binding("data")
                .metadata
                .name
                .as_deref(),
            Some("spark-cluster-configmaps-data")
        );
        assert_eq!(
            cluster_config_map_guard_binding("data").spec.policy_name,
            "spark-cluster-configmaps"
        );
    }

    #[test]
    fn the_cluster_validations_are_the_batch_validations_without_their_secret_arm() {
        let cluster = cluster_pod_guard_policy()
            .spec
            .unwrap()
            .validations
            .unwrap();
        let batch = batch_pod_guard_policy().spec.unwrap().validations.unwrap();
        let secret = |v: &Validation| {
            v.expression.contains("secretKeyRef") || v.expression.contains("secretRef")
        };
        let cluster_plain: Vec<_> = cluster.iter().filter(|v| !secret(v)).cloned().collect();
        let batch_plain: Vec<_> = batch.iter().filter(|v| !secret(v)).cloned().collect();
        assert_eq!(cluster_plain, batch_plain);
        // The two Secret rules differ: the batch path may read stardelt-s3-creds until #494,
        // a group cluster's executors may read no Secret at all (#75).
        for rule in cluster.iter().filter(|v| secret(v)) {
            assert!(
                !rule.expression.contains("stardelt-s3-creds"),
                "{}",
                rule.expression
            );
        }
        assert!(
            batch
                .iter()
                .filter(|v| secret(v))
                .all(|v| v.expression.contains("stardelt-s3-creds")),
            "the batch path's two Secret rules still name the platform key"
        );
    }

    #[test]
    fn the_stream_config_map_policy_matches_only_the_stream_driver() {
        let policy = stream_config_map_guard_policy();
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-stream-configmaps")
        );
        assert!(policy.metadata.namespace.is_none());
        let spec = policy.spec.as_ref().expect("spec");
        let conditions = spec.match_conditions.as_ref().expect("match conditions");
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].name, "created-by-spark-stream-driver");
        assert!(conditions[0].expression.contains(":spark-stream-driver'"));
        assert!(!conditions[0].expression.contains(":spark-connect'"));
        assert!(!conditions[0].expression.contains(":spark-batch-driver'"));
        let validations: Vec<String> = spec
            .validations
            .as_ref()
            .expect("validations")
            .iter()
            .map(|v| v.expression.clone())
            .collect();
        assert_eq!(
            validations,
            vec![
                "request.name.startsWith('spark-') && request.name.endsWith('-conf-map')"
                    .to_string()
            ]
        );
        assert_eq!(
            stream_config_map_guard_binding("data")
                .metadata
                .name
                .as_deref(),
            Some("spark-stream-configmaps-data")
        );
        assert_eq!(
            stream_config_map_guard_binding("data").spec.policy_name,
            "spark-stream-configmaps"
        );
    }

    #[test]
    fn the_stream_driver_has_the_batch_driver_rules() {
        assert_eq!(
            stream_driver_role("stardelt").rules,
            batch_driver_role("stardelt").rules,
            "the stream driver holds the batch driver's rules, so the two cannot drift"
        );
        let sa = stream_driver_service_account("stardelt");
        assert_eq!(sa.metadata.name.as_deref(), Some("spark-stream-driver"));
        assert_eq!(sa.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = sa.metadata.labels.as_ref().expect("labels");
        assert_eq!(
            labels.get("app.kubernetes.io/name"),
            None,
            "the platform twin carries no name label (D44)"
        );
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(
            sa.automount_service_account_token, None,
            "the stream driver creates pods, so it keeps the default and mounts its token"
        );
        let binding = stream_driver_role_binding("stardelt");
        assert_eq!(binding.role_ref.kind, "Role");
        assert_eq!(binding.role_ref.name, "spark-stream-driver");
        let subjects = binding.subjects.expect("subjects");
        assert_eq!(subjects.len(), 1);
        assert_eq!(subjects[0].name, "spark-stream-driver");
        assert_eq!(subjects[0].namespace.as_deref(), Some("stardelt"));
        assert_eq!(
            stream_pod_guard_binding("data").metadata.name.as_deref(),
            Some("spark-stream-executor-pods-data")
        );
    }

    /// Every Rule the operator creates must be grantable from its own ClusterRole: RBAC
    /// escalation control refuses a Role that grants a verb the creator does not hold, with a
    /// 403 on the Role (operator#773, measured on the lab 2026-11-15: every `SparkCluster`
    /// failed because `spark-cluster-driver` carries `deletecollection` on pods).
    #[test]
    fn the_chart_grants_every_verb_the_driver_roles_need() {
        let chart = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../chart/templates/operator.yaml"
        ));
        let doc = chart
            .split("\n---")
            .find(|doc| doc.contains("kind: ClusterRole"))
            .expect("the chart carries the operator's ClusterRole");
        let role: k8s_openapi::api::rbac::v1::ClusterRole =
            serde_yaml::from_str(doc).expect("the ClusterRole parses");
        let known = role.rules.unwrap_or_default();

        let covers = |resource: &str, verb: &str| {
            known.iter().any(|rule| {
                let groups = rule.api_groups.clone().unwrap_or_default();
                let resources = rule.resources.clone().unwrap_or_default();
                groups.iter().any(|g| g == "*" || g.is_empty())
                    && resources.iter().any(|r| r == "*" || r == resource)
                    && rule.verbs.iter().any(|v| v == verb)
            })
        };

        for rule in pod_and_config_map_rules() {
            for resource in rule.resources.unwrap_or_default() {
                for verb in &rule.verbs {
                    assert!(
                        covers(&resource, verb),
                        "the operator does not grant itself {verb} on {resource}, so it cannot \
                         create a Role that does (spark.rs `pod_and_config_map_rules`)"
                    );
                }
            }
        }
    }

    #[test]
    fn the_confmap_janitor_may_only_delete_configmaps_by_name() {
        let janitor = confmap_janitor_role("stardelt");
        assert_eq!(
            janitor.metadata.name.as_deref(),
            Some("spark-confmap-janitor")
        );
        let rules = janitor.rules.as_ref().expect("rules");
        assert_eq!(rules.len(), 2, "the janitor holds exactly two rules");
        let rule = &rules[0];
        assert_eq!(rule.api_groups, Some(vec![String::new()]));
        assert_eq!(
            rule.resources.as_ref().unwrap(),
            &vec!["configmaps".to_string()]
        );
        assert_eq!(
            rule.verbs,
            vec!["get".to_string(), "list".to_string(), "delete".to_string()]
        );
        assert!(
            !rule.verbs.contains(&"deletecollection".to_string()),
            "a collection delete would take every ConfigMap in the namespace (platform#1121)"
        );
        assert!(rule.resource_names.is_none(), "the script filters by name");

        let pods_rule = &rules[1];
        assert_eq!(pods_rule.api_groups, Some(vec![String::new()]));
        assert_eq!(
            pods_rule.resources.as_ref().unwrap(),
            &vec!["pods".to_string()],
            "the script lists pods to keep every ConfigMap a pod mounts (platform#1585)"
        );
        assert_eq!(pods_rule.verbs, vec!["get".to_string(), "list".to_string()]);
        assert!(
            !pods_rule.verbs.contains(&"delete".to_string()),
            "the janitor must never delete pods"
        );
    }

    #[test]
    fn the_confmap_janitor_runs_restricted() {
        let cron = confmap_janitor_cron_job("stardelt");
        assert_eq!(cron.metadata.name.as_deref(), Some("spark-confmap-janitor"));
        let spec = &cron.spec;
        assert_eq!(spec.schedule, "*/15 * * * *");
        assert_eq!(spec.concurrency_policy.as_deref(), Some("Forbid"));
        assert_eq!(spec.successful_jobs_history_limit, Some(1));
        assert_eq!(spec.failed_jobs_history_limit, Some(3));
        let job_spec = spec.job_template.spec.as_ref().expect("job spec");
        assert_eq!(job_spec.backoff_limit, Some(1));
        let pod = job_spec.template.spec.as_ref().expect("pod spec");
        assert_eq!(
            pod.service_account_name.as_deref(),
            Some("spark-confmap-janitor")
        );
        let pod_sc = pod.security_context.as_ref().expect("pod securityContext");
        assert_eq!(pod_sc.run_as_non_root, Some(true));
        assert_eq!(pod_sc.run_as_user, Some(65534));
        assert_eq!(
            pod_sc.seccomp_profile.as_ref().unwrap().type_,
            "RuntimeDefault"
        );

        assert_eq!(pod.containers.len(), 1);
        let c = &pod.containers[0];
        assert_eq!(c.name, "janitor");
        assert_eq!(c.image.as_deref(), Some(CONFMAP_JANITOR_IMAGE));
        assert_eq!(
            c.command,
            Some(vec![
                "bash".to_string(),
                "/opt/scripts/spark-confmap-janitor.sh".to_string()
            ])
        );
        let c_sc = c
            .security_context
            .as_ref()
            .expect("container securityContext");
        assert_eq!(c_sc.allow_privilege_escalation, Some(false));
        assert_eq!(
            c_sc.capabilities.as_ref().unwrap().drop.as_ref().unwrap(),
            &vec!["ALL".to_string()]
        );

        let mount = c
            .volume_mounts
            .as_ref()
            .expect("volume_mounts")
            .iter()
            .find(|m| m.mount_path == "/opt/scripts")
            .expect("the script is mounted at /opt/scripts");
        assert_eq!(mount.read_only, Some(true));
        let volume = pod
            .volumes
            .as_ref()
            .expect("volumes")
            .iter()
            .find(|v| v.name == mount.name)
            .expect("the script volume");
        let source = volume.config_map.as_ref().expect("configMap volume");
        assert_eq!(source.name, "spark-confmap-janitor");
        assert_eq!(source.default_mode, Some(0o555));

        let data = confmap_janitor_config_map("stardelt").data.expect("data");
        let script = data
            .get("spark-confmap-janitor.sh")
            .expect("the ConfigMap key is spark-confmap-janitor.sh");
        assert!(!script.is_empty());
        assert!(script.starts_with("#!/usr/bin/env bash"));
        // The pods rule above exists for this line of the script (platform#1585): the cheapest
        // drift signal until a cross-repo byte test exists.
        assert!(CONFMAP_JANITOR_SCRIPT.contains("referenced by a pod"));
        // Rule 3 keeps the shared Connect server's map (stardelt#215): the operator's copy was
        // missing it, and the janitor deleted the map while every query hung.
        assert!(CONFMAP_JANITOR_SCRIPT.contains("created by a live spark driver"));
    }
}
