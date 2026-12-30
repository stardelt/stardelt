//! Nova, the user interface and API (master spec §5): the objects that give it an identity in
//! the cluster — ServiceAccount, Service and the Roles that say what it may read and change.
//! Pure builders: they return typed objects and touch no cluster. The Deployment, the state
//! store and the controller step that applies them come in later pieces (operator#55,
//! `design/operator-parity.md` step O1a).
//!
//! Every field mirrors `stardelt-platform` `chart/templates/nova.yaml` (the umbrella chart; the
//! manifest `manifests/nova-deployment.yaml` grants the same set since platform#473). There is
//! one definition of Nova's permissions here, and a test that lists them all.

use std::collections::BTreeMap;

use k8s_openapi::api::{
    admissionregistration::v1::{
        MatchCondition, MatchResources, NamedRuleWithOperations, ValidatingAdmissionPolicy,
        ValidatingAdmissionPolicyBinding, ValidatingAdmissionPolicyBindingSpec,
        ValidatingAdmissionPolicySpec, Validation,
    },
    apps::v1::{Deployment, DeploymentSpec},
    core::v1::{
        Capabilities, ConfigMapKeySelector, Container, ContainerPort, EnvVar, EnvVarSource,
        HTTPGetAction, KeyToPath, LocalObjectReference, ObjectFieldSelector, PodSecurityContext,
        PodSpec, PodTemplateSpec, Probe, ProjectedVolumeSource, ResourceRequirements,
        SeccompProfile, SecretKeySelector, SecretProjection, SecurityContext, Service,
        ServiceAccount, ServicePort, ServiceSpec, Volume, VolumeMount, VolumeProjection,
    },
    rbac::v1::{ClusterRole, ClusterRoleBinding, PolicyRule, Role, RoleBinding, RoleRef, Subject},
};
use k8s_openapi::apimachinery::pkg::{
    api::resource::Quantity, apis::meta::v1::LabelSelector, util::intstr::IntOrString,
};
use kube::api::ObjectMeta;

use crate::{
    crd::McpSpec,
    keycloak::IdentitySecret,
    prerequisites::{S3_SECRET, WAREHOUSE, s3_endpoint},
};

/// Name of the ServiceAccount, the Service, the Deployment and of `app.kubernetes.io/name`.
pub const NAME: &str = "nova";
/// Label only Deployment `nova`'s pods may carry (#3057; the `platform/manifests/nova-deployment.yaml`
/// `nova-pod-label-*` policies enforce it).
pub const POD_LABEL: &str = "stardelt.io/nova-pod";
/// Role that lets Nova read the workloads of its namespace (the pins shown on the Health page).
pub const WORKLOAD_READER_ROLE: &str = "nova-workload-reader";
/// Role for the `Connection` resources (the Connections page and the break-glass notice).
pub const CONNECTIONS_ROLE: &str = "nova-connections";
/// Role for Delta Sharing: reading `Share` and `Recipient` resources (stardelt/stardelt#49).
pub const SHARING_ROLE: &str = "nova-sharing";
/// Role for the platform resources Nova lists and changes (pipelines, catalogs, warehouses).
pub const PIPELINES_ROLE: &str = "nova-pipelines";
/// Role for the agent feature: reading the `AgentPod` that says whose a pod is. Nothing else:
/// the pod itself is the operator's, and Nova never touches a Pod.
pub const AGENT_ROLE: &str = "nova-agent";
/// Role for the managed agent pod's routes (stardelt/stardelt#2384 slice 3b): create, read,
/// patch the heartbeat and delete the person's own `AgentPod`, and patch its `status`. The
/// platform paths grant the same six pairs in the Role of the same name (PR #2521); this
/// builder did not, so an operator install answered 403 where a manifest install worked
/// (stardelt/stardelt#2509). Nova does not write the pod itself — the operator owns it.
pub const AGENT_PODS_ROLE: &str = "nova-agentpods";
/// ClusterRole that lets Nova ask the API server whether an agent pod's token is real. A
/// TokenReview is cluster-scoped, so this pair cannot live in the Role above. The name carries
/// the namespace so two instances on one cluster do not fight over one ClusterRole.
pub fn token_reviewer_name(namespace: &str) -> String {
    format!("nova-agent-token-reviewer-{namespace}")
}
/// The ConfigMap the identity contract is published in (decision D20); Nova reads its sign-in
/// settings from it.
pub const IDENTITY_CONFIG_MAP: &str = "stardelt-identity";
/// Secret that holds the key that signs Nova's session cookies (key `session`).
pub const SESSION_SECRET: &str = "stardelt-nova-session";
/// The session key as a generated Secret: one key, created once and never rotated (rotating it
/// signs everybody out). Nova refuses to start with fewer than 32 bytes; a generated value has 48.
pub const SESSION: IdentitySecret = IdentitySecret {
    name: SESSION_SECRET,
    fixed: &[],
    generated: &["session"],
    fernet: &[],
};
/// Secret that holds the bearer token Trino's query-log event listener presents to Nova's
/// internal endpoint (key `token`). Nova turns the collector off without it.
/// Mirrors stardelt-platform/scripts/nova-events-token.sh.
pub const EVENTS_SECRET: &str = "nova-events";
/// The token as a generated Secret: one key, created once and kept, like the session key.
pub const EVENTS: IdentitySecret = IdentitySecret {
    name: EVENTS_SECRET,
    fixed: &[],
    generated: &["token"],
    fernet: &[],
};
/// Secret that CloudNative-PG generates for the state store; its `uri` key is a complete URL.
pub const DATABASE_SECRET: &str = "nova-pg-app";
/// Bucket for published notebooks (the object store versions it).
pub const NOTEBOOK_BUCKET: &str = "notebooks";

/// The pod labels, the Deployment selector and the Service selector.
pub fn name_selector() -> BTreeMap<String, String> {
    BTreeMap::from([("app.kubernetes.io/name".to_string(), NAME.to_string())])
}

fn part_of() -> BTreeMap<String, String> {
    BTreeMap::from([(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    )])
}

fn meta(name: &str, namespace: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.into()),
        namespace: Some(namespace.into()),
        labels: Some(part_of()),
        ..ObjectMeta::default()
    }
}

/// The metadata of a cluster-scoped object: a `ClusterRole` must carry no `metadata.namespace`.
fn cluster_meta(name: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.into()),
        labels: Some(part_of()),
        ..ObjectMeta::default()
    }
}

/// The identity Nova's pod runs as.
pub fn service_account(namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: ObjectMeta {
            labels: Some({
                let mut labels = name_selector();
                labels.extend(part_of());
                labels
            }),
            ..meta(NAME, namespace)
        },
        ..ServiceAccount::default()
    }
}

/// The Service in front of Nova: `http` for the user interface and the API, `internal` for the
/// query-log collector (a second listener that no Ingress routes; reachable inside the cluster
/// only).
pub fn service(namespace: &str) -> Service {
    let port = |name: &str, port: i32| ServicePort {
        name: Some(name.into()),
        port,
        target_port: Some(IntOrString::String(name.into())),
        ..ServicePort::default()
    };
    Service {
        metadata: ObjectMeta {
            labels: Some(name_selector()),
            ..meta(NAME, namespace)
        },
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".into()),
            selector: Some(name_selector()),
            ports: Some(vec![port("http", 8080), port("internal", 8081)]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

fn rule(resources: &[&str], verbs: &[&str], group: &str) -> PolicyRule {
    PolicyRule {
        api_groups: Some(vec![group.into()]),
        resources: Some(resources.iter().map(|r| r.to_string()).collect()),
        verbs: verbs.iter().map(|v| v.to_string()).collect(),
        ..PolicyRule::default()
    }
}

fn role(name: &str, namespace: &str, rules: Vec<PolicyRule>) -> Role {
    Role {
        metadata: meta(name, namespace),
        rules: Some(rules),
    }
}

/// The six Roles of Nova. It writes nothing outside these: no Secret, no wildcard.
pub fn roles(namespace: &str) -> Vec<Role> {
    vec![
        // The pins and the digests shown on the Health page; it writes nothing. The ConfigMap
        // read is the Compute page's `<deployment>-config` (stardelt-nova#271, #328), which the
        // platform paths have granted for longer than this builder did (stardelt/stardelt#2509).
        role(
            WORKLOAD_READER_ROLE,
            namespace,
            vec![
                rule(&["deployments", "statefulsets"], &["get", "list"], "apps"),
                rule(&["configmaps"], &["get", "list"], ""),
            ],
        ),
        // The Connections page lists the resources and, for a group connection, creates and
        // deletes them; `patch` is the break-glass notice (one annotation), without which a
        // break-glass read answers nothing. The credential itself lives in the secret store.
        role(
            CONNECTIONS_ROLE,
            namespace,
            vec![rule(
                &["connections"],
                &["get", "list", "create", "delete", "patch"],
                "stardelt.io",
            )],
        ),
        // Delta Sharing (stardelt/stardelt#49 slice 2): Nova reads `Share` and `Recipient`
        // resources to issue recipient tokens and answer the protocol discovery calls.
        role(
            SHARING_ROLE,
            namespace,
            vec![rule(
                &["shares", "recipients"],
                &["get", "list"],
                "stardelt.io",
            )],
        ),
        // The Pipelines page lists `Pipeline` resources and Schedule creates, replaces (`PUT`,
        // hence update not patch) and deletes them; `ServicePrincipal`, `Catalog` and
        // `SqlWarehouse` resources are read for the group, permission and compute views
        // (a catalog is also patched by the administrators' view). `StreamApp` resources are read
        // for the Streams page and written for the stream's create/update (D42,
        // stardelt-nova#617). `SparkCluster` resources are listed and patched for the Compute page
        // (internal#161 slice 5a); create and delete are the administrator's form.
        // `create` on both is the administrator's New team space (internal#106 decision 3),
        // stardelt-platform#785: without it an operator install answers 502 where a manifest
        // install works.
        role(
            PIPELINES_ROLE,
            namespace,
            vec![
                rule(
                    &["pipelines"],
                    &["get", "list", "watch", "create", "update", "delete"],
                    "stardelt.io",
                ),
                rule(
                    &["serviceprincipals"],
                    &["get", "list", "create"],
                    "stardelt.io",
                ),
                // A deploy principal's owner group lives on its `DeployStage` (#57, #1038);
                // `list` is the CI sign-in (#1845). Read-only, as in the platform paths
                // (stardelt/stardelt#2509).
                rule(&["deploystages"], &["get", "list"], "stardelt.io"),
                // Streams (stardelt-nova#617 decision 2, stardelt-platform#879): `patch` is stop/resume;
                // `create` and `delete` are the team's own stream, written through Nova's streams API.
                rule(
                    &["streamapps"],
                    &["get", "list", "patch", "create", "delete"],
                    "stardelt.io",
                ),
                // The Compute page and Start/Stop (internal#161 slice 5a): list the
                // `SparkCluster` resources and patch `spec.state`; create and delete are the
                // administrator's cluster form (slice 5), and update is its Edit form, which
                // replaces an existing cluster as a whole (a PUT of the object, not a patch).
                // Stardelt-nova#632 and stardelt-platform#823 add the same six pairs to the
                // platform paths.
                rule(
                    &["sparkclusters"],
                    &["get", "list", "patch", "create", "delete", "update"],
                    "stardelt.io",
                ),
                rule(
                    &["catalogs"],
                    &["get", "list", "patch", "create"],
                    "stardelt.io",
                ),
                // The Volumes page (#2768, #2861): the platform namespace's `Volume` resources,
                // read only. Creating and changing them is the administrator's later slice (#93).
                rule(&["volumes"], &["get", "list"], "stardelt.io"),
                // `patch` is the two activity annotations the engine's scaler reads
                // (platform#131 step A); metadata only, never a spec or a status.
                rule(&["sqlwarehouses"], &["get", "list", "patch"], "stardelt.io"),
                // Model endpoints (operator#609 slice b): Nova reads them and writes its probe into
                // `status`. It never creates or deletes one; that is the administrator's.
                rule(
                    &["modelendpoints"],
                    &["get", "list", "watch"],
                    "stardelt.io",
                ),
                rule(&["modelendpoints/status"], &["patch"], "stardelt.io"),
            ],
        ),
        // The Agent (#2384): an agent pod calls Nova with its projected token, Nova asks the API
        // server who it is (the ClusterRole below), and reads the `AgentPod` that records whose pod
        // the operator made. `get` only here; the routes' create/patch/delete and the status
        // heartbeat are the Role below.
        role(
            AGENT_ROLE,
            namespace,
            vec![rule(&["agentpods"], &["get"], "stardelt.io")],
        ),
        // The managed agent pod's routes (#2384 slice 3b, #2495): start (create), read, the
        // heartbeat and stop (patch), delete; the `status` patch is the phase Nova shows and the
        // idle stop the operator records.
        // The same pairs as the platform Role `nova-agentpods` (PR #2521, #2509).
        role(
            AGENT_PODS_ROLE,
            namespace,
            vec![
                rule(
                    &["agentpods"],
                    &["get", "list", "create", "delete", "patch"],
                    "stardelt.io",
                ),
                rule(&["agentpods/status"], &["patch"], "stardelt.io"),
            ],
        ),
    ]
}

/// One RoleBinding per Role, binding it to ServiceAccount `nova`; the binding has the name of
/// its Role.
pub fn role_bindings(namespace: &str) -> Vec<RoleBinding> {
    roles(namespace)
        .into_iter()
        .map(|role| {
            let name = role.metadata.name.clone().unwrap_or_default();
            RoleBinding {
                metadata: meta(&name, namespace),
                role_ref: RoleRef {
                    api_group: Some("rbac.authorization.k8s.io".into()),
                    kind: "Role".into(),
                    name,
                },
                subjects: Some(vec![Subject {
                    kind: "ServiceAccount".into(),
                    name: NAME.into(),
                    namespace: Some(namespace.into()),
                    ..Subject::default()
                }]),
            }
        })
        .collect()
}

/// The ClusterRole Nova may use to verify an agent pod's token, and the binding to Nova's
/// ServiceAccount. Exactly one rule: `create` on `tokenreviews` in `authentication.k8s.io`.
/// No `subjectaccessreviews`, no `pods`, no other verb.
pub fn token_reviewer(namespace: &str) -> ClusterRole {
    ClusterRole {
        metadata: cluster_meta(&token_reviewer_name(namespace)),
        rules: Some(vec![rule(
            &["tokenreviews"],
            &["create"],
            "authentication.k8s.io",
        )]),
        ..ClusterRole::default()
    }
}

/// Binds the token reviewer to ServiceAccount `nova` in `namespace`.
pub fn token_reviewer_binding(namespace: &str) -> ClusterRoleBinding {
    ClusterRoleBinding {
        metadata: cluster_meta(&token_reviewer_name(namespace)),
        role_ref: RoleRef {
            api_group: Some("rbac.authorization.k8s.io".into()),
            kind: "ClusterRole".into(),
            name: token_reviewer_name(namespace),
        },
        subjects: Some(vec![Subject {
            kind: "ServiceAccount".into(),
            name: NAME.into(),
            namespace: Some(namespace.into()),
            ..Subject::default()
        }]),
    }
}

/// Name of the ValidatingAdmissionPolicy that reserves `stardelt.io/nova-pod` on pods.
pub const POD_LABEL_PODS_GUARD: &str = "nova-pod-label-pods";
/// Name of the ValidatingAdmissionPolicy that reserves `stardelt.io/nova-pod` on ReplicaSets.
pub const POD_LABEL_REPLICASETS_GUARD: &str = "nova-pod-label-replicasets";

pub fn pod_label_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: cluster_meta(POD_LABEL_PODS_GUARD),
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![NamedRuleWithOperations {
                    api_groups: Some(vec![String::new()]),
                    api_versions: Some(vec!["v1".into()]),
                    operations: Some(vec!["CREATE".into(), "UPDATE".into()]),
                    resources: Some(vec!["pods".into()]),
                    ..NamedRuleWithOperations::default()
                }]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "gains-the-nova-pod-label".into(),
                expression: "has(object.metadata.labels) && 'stardelt.io/nova-pod' in object.metadata.labels && (request.operation == 'CREATE' || !has(oldObject.metadata.labels) || !('stardelt.io/nova-pod' in oldObject.metadata.labels))".into(),
            }]),
            validations: Some(vec![
                Validation {
                    expression: "request.userInfo.username in ['system:serviceaccount:kube-system:replicaset-controller', 'system:kube-controller-manager']".into(),
                    message: Some("only the ReplicaSet controller may create a pod labelled stardelt.io/nova-pod".into()),
                    ..Validation::default()
                },
                Validation {
                    expression: "object.spec.serviceAccountName == 'nova'".into(),
                    message: Some("a pod labelled stardelt.io/nova-pod must run as ServiceAccount nova".into()),
                    ..Validation::default()
                },
                Validation {
                    expression: "has(object.metadata.ownerReferences) && object.metadata.ownerReferences.exists(r, r.kind == 'ReplicaSet' && has(r.controller) && r.controller && r.name.matches('^nova-[a-z0-9]+$'))".into(),
                    message: Some("a pod labelled stardelt.io/nova-pod must belong to a ReplicaSet of Deployment nova".into()),
                    ..Validation::default()
                },
            ]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

pub fn pod_label_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: cluster_meta(&format!("{POD_LABEL_PODS_GUARD}-{namespace}")),
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: POD_LABEL_PODS_GUARD.into(),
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

pub fn replica_set_label_policy() -> ValidatingAdmissionPolicy {
    ValidatingAdmissionPolicy {
        metadata: cluster_meta(POD_LABEL_REPLICASETS_GUARD),
        spec: Some(ValidatingAdmissionPolicySpec {
            failure_policy: Some("Fail".into()),
            match_constraints: Some(MatchResources {
                resource_rules: Some(vec![NamedRuleWithOperations {
                    api_groups: Some(vec!["apps".into()]),
                    api_versions: Some(vec!["v1".into()]),
                    operations: Some(vec!["CREATE".into(), "UPDATE".into()]),
                    resources: Some(vec!["replicasets".into()]),
                    ..NamedRuleWithOperations::default()
                }]),
                ..MatchResources::default()
            }),
            match_conditions: Some(vec![MatchCondition {
                name: "templates-the-nova-pod-label".into(),
                expression: "has(object.spec.template.metadata) && has(object.spec.template.metadata.labels) && 'stardelt.io/nova-pod' in object.spec.template.metadata.labels".into(),
            }]),
            validations: Some(vec![
                Validation {
                    expression: "request.userInfo.username in ['system:serviceaccount:kube-system:deployment-controller', 'system:serviceaccount:kube-system:generic-garbage-collector', 'system:kube-controller-manager']".into(),
                    message: Some("only the Deployment controller may write a ReplicaSet whose pods are labelled stardelt.io/nova-pod".into()),
                    ..Validation::default()
                },
                Validation {
                    expression: "request.operation != 'CREATE' || (has(object.metadata.ownerReferences) && object.metadata.ownerReferences.exists(r, r.kind == 'Deployment' && has(r.controller) && r.controller && r.name == 'nova'))".into(),
                    message: Some("a ReplicaSet whose pods are labelled stardelt.io/nova-pod must belong to Deployment nova".into()),
                    ..Validation::default()
                },
            ]),
            ..ValidatingAdmissionPolicySpec::default()
        }),
        status: None,
    }
}

pub fn replica_set_label_binding(namespace: &str) -> ValidatingAdmissionPolicyBinding {
    ValidatingAdmissionPolicyBinding {
        metadata: cluster_meta(&format!("{POD_LABEL_REPLICASETS_GUARD}-{namespace}")),
        spec: ValidatingAdmissionPolicyBindingSpec {
            policy_name: POD_LABEL_REPLICASETS_GUARD.into(),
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

fn value_env(name: &str, value: &str) -> EnvVar {
    EnvVar {
        name: name.into(),
        value: Some(value.into()),
        ..EnvVar::default()
    }
}

fn secret_env(name: &str, secret: &str, key: &str, optional: bool) -> EnvVar {
    EnvVar {
        name: name.into(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: secret.into(),
                key: key.into(),
                optional: Some(optional),
            }),
            ..EnvVarSource::default()
        }),
        ..EnvVar::default()
    }
}

fn identity_env(name: &str, key: &str) -> EnvVar {
    EnvVar {
        name: name.into(),
        value_from: Some(EnvVarSource {
            config_map_key_ref: Some(ConfigMapKeySelector {
                name: IDENTITY_CONFIG_MAP.into(),
                key: key.into(),
                optional: Some(true),
            }),
            ..EnvVarSource::default()
        }),
        ..EnvVar::default()
    }
}

/// The environment of the Nova container: the settings a lakehouse needs. Every reference to
/// something that may not exist yet (the identity contract, the OIDC client, the session key,
/// the Trino CA, the events token) is optional, so Nova starts without it and runs in
/// development mode; only the state store and the object-store keys are required. The settings
/// for the catalog client, the secret store and Airflow arrive with those components.
fn env(
    namespace: &str,
    base_domain: Option<&str>,
    airflow: bool,
    mcp: &McpSpec,
    default_theme: crate::crd::Theme,
) -> Vec<EnvVar> {
    let mut env = vec![
        identity_env("NOVA_TRINO_URL", "trinoUrl"),
        secret_env("NOVA_TRINO_CA_PEM", "trino-ca", "tls.crt", true),
        value_env(
            "NOVA_LAKEKEEPER_URL",
            &format!("http://lakekeeper.{namespace}.svc.cluster.local:8181"),
        ),
        value_env("NOVA_WAREHOUSE_NAME", WAREHOUSE),
        value_env("NOVA_DEV_USER", "stardelt-dev"),
        value_env("NOVA_DEFAULT_THEME", default_theme.as_str()),
        identity_env("NOVA_AUTH_MODE", "authMode"),
        identity_env("NOVA_PUBLIC_URL", "publicUrl"),
        identity_env("NOVA_OIDC_ISSUER", "issuerUrl"),
        value_env("NOVA_OIDC_CLIENT_ID", "nova"),
        secret_env(
            "NOVA_OIDC_CLIENT_SECRET",
            "stardelt-oidc-clients",
            "nova",
            true,
        ),
        secret_env("NOVA_SESSION_SECRET", SESSION_SECRET, "session", true),
        identity_env("NOVA_OIDC_ADMIN_GROUP", "adminGroup"),
        // The optional showback rate (stardelt/stardelt#1489): a price per CPU-hour and its
        // currency, both in the identity ConfigMap so a re-apply cannot prune them.
        identity_env("NOVA_CPU_HOUR_PRICE", "cpuHourPrice"),
        identity_env("NOVA_CPU_HOUR_CURRENCY", "cpuHourCurrency"),
        value_env("NOVA_S3_URL", &s3_endpoint(namespace)),
        secret_env("NOVA_S3_ACCESS_KEY", S3_SECRET, "access-key", false),
        secret_env("NOVA_S3_SECRET_KEY", S3_SECRET, "secret-key", false),
        value_env("NOVA_S3_NOTEBOOK_BUCKET", NOTEBOOK_BUCKET),
        // Forward the signed-in person's own token to Trino instead of acting as one shared user.
        value_env("NOVA_FORWARD_IDENTITY", "1"),
        EnvVar {
            name: "POD_NAMESPACE".into(),
            value_from: Some(EnvVarSource {
                field_ref: Some(ObjectFieldSelector {
                    field_path: "metadata.namespace".into(),
                    ..ObjectFieldSelector::default()
                }),
                ..EnvVarSource::default()
            }),
            ..EnvVar::default()
        },
        // Not optional: a missing state store keeps the pod in CreateContainerConfigError
        // instead of starting a Nova that silently runs without its database.
        secret_env("NOVA_DATABASE_URL", DATABASE_SECRET, "uri", false),
        // The query-log collector: a second listener that no Ingress routes.
        value_env("NOVA_INTERNAL_ADDR", "0.0.0.0:8081"),
        secret_env("NOVA_EVENTS_TOKEN", "nova-events", "token", true),
        // The hub's service API: Nova reads the person's workspace state and starts or
        // stops their server (stardelt-nova#652 W3). The chart generates the token;
        // optional so a Nova that starts before `make install-notebooks` is not wedged.
        value_env("NOVA_JUPYTERHUB_API_URL", "http://hub:8081/hub/api"),
        secret_env(
            "NOVA_JUPYTERHUB_API_TOKEN",
            "hub",
            "hub.services.nova.apiToken",
            true,
        ),
        // Must equal `cull.timeout` in values/jupyterhub.yaml — the culler is what stops
        // an idle server; Nova only counts down.
        value_env("NOVA_WORKSPACE_IDLE_SECONDS", "3600"),
        value_env("RUST_LOG", "info,tower_http=info"),
    ];
    if let Some(domain) = base_domain {
        env.push(value_env("NOVA_BASE_DOMAIN", domain));
    }
    // The Pipelines page reads runs and logs with the service user Airflow's install creates. The
    // address is the Service of the release `airflow` in this namespace.
    if airflow {
        env.push(value_env(
            "NOVA_AIRFLOW_URL",
            "http://airflow-api-server:8080",
        ));
        env.push(value_env("NOVA_AIRFLOW_USER", "nova-api"));
        env.push(secret_env(
            "NOVA_AIRFLOW_PASSWORD",
            crate::airflow::NOVA_API_SECRET,
            "password",
            false,
        ));
    }
    // Nova's Superset service account for dashboard bundles (#115): the Secret
    // `scripts/app-secrets.sh` writes. Optional, so an install without it keeps running.
    env.push(secret_env(
        "NOVA_SUPERSET_PASSWORD",
        "superset-nova",
        "password",
        true,
    ));
    // The hosted MCP endpoint (operator#69 slice 1). Nothing is rendered when it is off.
    if mcp.enabled {
        let audience = mcp
            .audience
            .clone()
            .filter(|a| !a.trim().is_empty())
            .or_else(|| base_domain.map(|domain| format!("https://{domain}/mcp")))
            .expect("the CRD rule requires baseDomain or mcp.audience when mcp.enabled");
        env.push(value_env("NOVA_MCP_ENABLED", "1"));
        env.push(value_env("NOVA_MCP_AUDIENCE", &audience));
        if let Some(rows) = mcp.max_rows {
            env.push(value_env("NOVA_MCP_MAX_ROWS", &rows.to_string()));
        }
        if let Some(seconds) = mcp.query_timeout_seconds {
            env.push(value_env(
                "NOVA_MCP_QUERY_TIMEOUT_SECS",
                &seconds.to_string(),
            ));
        }
        if let Some(clients) = mcp.allowed_clients.as_ref().filter(|c| !c.is_empty()) {
            env.push(value_env("NOVA_MCP_ALLOWED_CLIENTS", &clients.join(",")));
        }
        if let Some(groups) = mcp.allowed_groups.as_ref().filter(|g| !g.is_empty()) {
            env.push(value_env("NOVA_MCP_ALLOWED_GROUPS", &groups.join(",")));
        }
        if let Some(calls) = mcp.calls_per_minute {
            env.push(value_env("NOVA_MCP_CALLS_PER_MINUTE", &calls.to_string()));
        }
        if let Some(writes) = mcp.writes_per_hour {
            env.push(value_env("NOVA_MCP_WRITES_PER_HOUR", &writes.to_string()));
        }
        if let Some(days) = mcp.audit_retention_days {
            env.push(value_env(
                "NOVA_MCP_AUDIT_RETENTION_DAYS",
                &days.to_string(),
            ));
        }
    }
    env
}

fn quantities(values: [(&str, &str); 2]) -> std::collections::BTreeMap<String, Quantity> {
    values
        .into_iter()
        .map(|(name, value)| (name.to_string(), Quantity(value.into())))
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn container(
    image: &str,
    namespace: &str,
    base_domain: Option<&str>,
    airflow: bool,
    mcp: &McpSpec,
    models: &[ModelKey],
    volume_keys: &[VolumeKey],
    default_theme: crate::crd::Theme,
) -> Container {
    let port = |name: &str, container_port: i32| ContainerPort {
        name: Some(name.into()),
        container_port,
        ..ContainerPort::default()
    };
    Container {
        name: NAME.into(),
        image: Some(image.into()),
        // Digest-pinned images never change under a tag, so a cached image stays usable when
        // the registry is unreachable.
        image_pull_policy: Some("IfNotPresent".into()),
        ports: Some(vec![port("http", 8080), port("internal", 8081)]),
        env: Some(env(namespace, base_domain, airflow, mcp, default_theme)),
        volume_mounts: {
            let mut mounts = Vec::new();
            if !models.is_empty() {
                mounts.push(VolumeMount {
                    name: MODEL_KEYS_VOLUME.into(),
                    mount_path: MODEL_KEYS_PATH.into(),
                    read_only: Some(true),
                    ..VolumeMount::default()
                });
            }
            if !volume_keys.is_empty() {
                mounts.push(VolumeMount {
                    name: VOLUME_KEYS_VOLUME.into(),
                    mount_path: VOLUME_KEYS_PATH.into(),
                    read_only: Some(true),
                    ..VolumeMount::default()
                });
            }
            if mounts.is_empty() {
                None
            } else {
                Some(mounts)
            }
        },
        readiness_probe: Some(Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/api/health".into()),
                port: IntOrString::String("http".into()),
                ..HTTPGetAction::default()
            }),
            initial_delay_seconds: Some(2),
            period_seconds: Some(5),
            ..Probe::default()
        }),
        resources: Some(ResourceRequirements {
            requests: Some(quantities([("cpu", "50m"), ("memory", "64Mi")])),
            limits: Some(quantities([("cpu", "1"), ("memory", "256Mi")])),
            ..ResourceRequirements::default()
        }),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            read_only_root_filesystem: Some(true),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".into()]),
                ..Capabilities::default()
            }),
            ..SecurityContext::default()
        }),
        ..Container::default()
    }
}

/// One model endpoint's key as the kubelet projects it (operator#609 slice c1): the key of
/// the `Connection`'s synced Secret `conn-<connection>` lands at `<mount>/<endpoint>/key`.
/// Nova never reads a Secret through the API.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelKey {
    pub endpoint: String,
    pub connection: String,
    pub key: String,
}

/// Where the projected keys are mounted in Nova's container.
pub const MODEL_KEYS_PATH: &str = "/var/run/stardelt/models";
/// Name of the one projected volume.
const MODEL_KEYS_VOLUME: &str = "model-keys";

/// One external volume's `s3` connection as the kubelet projects it: the fields of the
/// `Connection`'s synced Secret `conn-<connection>` land under `<mount>/<connection>/`.
/// Nova never reads a Secret through the API.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeKey {
    pub connection: String,
}

/// Where the projected volume credentials are mounted in Nova's container.
pub const VOLUME_KEYS_PATH: &str = "/var/run/stardelt/volume-keys";
/// Name of the projected volume for external volume credentials.
const VOLUME_KEYS_VOLUME: &str = "volume-keys";

/// The Nova image the operator installs: [`crate::provision::NOVA_IMAGE`] unless
/// `STARDELT_OVERRIDE_NOVA_IMAGE` names a digest-pinned override of the Nova repository.
pub fn image() -> String {
    image_with(|name| std::env::var(name).ok())
}

/// [`image`] with an injected environment lookup, so tests can exercise the wiring
/// without mutating the process environment.
pub fn image_with<F>(lookup: F) -> String
where
    F: Fn(&str) -> Option<String>,
{
    crate::provision::image_override_with(
        crate::provision::NOVA_IMAGE_OVERRIDE_ENV,
        crate::provision::NOVA_IMAGE,
        crate::provision::NOVA_IMAGE_REPOSITORY,
        lookup,
    )
}

/// The Nova Deployment: one replica, running as ServiceAccount `nova` without root and with a
/// read-only filesystem. `image` is the reference to run (pinned by digest in a real install);
/// `base_domain` is the domain the applications are served under, used for the links Nova shows
/// to the other applications (none when it is `None`). `airflow` adds the three variables that
/// point Nova at the Airflow of the `pipelines` pillar; `mcp` adds the two of the hosted MCP
/// endpoint when it is enabled; `models` are the model endpoint keys projected into the pod;
/// `volume_keys` are the external volume connection credentials projected into the pod;
/// `default_theme` is the instance theme Nova serves for people who have not chosen one.
#[allow(clippy::too_many_arguments)]
pub fn deployment(
    namespace: &str,
    image: &str,
    base_domain: Option<&str>,
    airflow: bool,
    mcp: &McpSpec,
    models: &[ModelKey],
    volume_keys: &[VolumeKey],
    default_theme: crate::crd::Theme,
) -> Deployment {
    let mut labels = name_selector();
    labels.extend(part_of());
    // The pod template carries the reserved label on top of the Deployment's own labels; the
    // selector stays `{ app.kubernetes.io/name: nova }` because it is immutable on a live Deployment.
    let mut pod_labels = labels.clone();
    pod_labels.insert(POD_LABEL.to_string(), "true".to_string());
    Deployment {
        metadata: ObjectMeta {
            labels: Some(labels.clone()),
            ..meta(NAME, namespace)
        },
        spec: DeploymentSpec {
            replicas: Some(1),
            selector: LabelSelector {
                match_labels: Some(name_selector()),
                ..LabelSelector::default()
            },
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(pod_labels),
                    ..ObjectMeta::default()
                }),
                spec: Some(PodSpec {
                    service_account_name: Some(NAME.into()),
                    security_context: Some(PodSecurityContext {
                        run_as_non_root: Some(true),
                        run_as_user: Some(65532),
                        run_as_group: Some(65532),
                        // The projected key files are mode 0440; the kubelet gives them this group.
                        fs_group: Some(65532),
                        seccomp_profile: Some(SeccompProfile {
                            type_: "RuntimeDefault".into(),
                            ..SeccompProfile::default()
                        }),
                        ..PodSecurityContext::default()
                    }),
                    // The registry credential of a private image; a missing Secret only means
                    // an anonymous pull.
                    image_pull_secrets: Some(vec![LocalObjectReference {
                        name: "ghcr-creds".into(),
                    }]),
                    volumes: {
                        let mut volumes = Vec::new();
                        if !models.is_empty() {
                            volumes.push(model_keys_volume(models));
                        }
                        if !volume_keys.is_empty() {
                            volumes.push(volume_keys_volume(volume_keys));
                        }
                        if volumes.is_empty() {
                            None
                        } else {
                            Some(volumes)
                        }
                    },
                    containers: vec![container(
                        image,
                        namespace,
                        base_domain,
                        airflow,
                        mcp,
                        models,
                        volume_keys,
                        default_theme,
                    )],
                    ..PodSpec::default()
                }),
            },
            ..DeploymentSpec::default()
        },
        ..Deployment::default()
    }
}

fn model_keys_volume(models: &[ModelKey]) -> Volume {
    Volume {
        name: MODEL_KEYS_VOLUME.into(),
        projected: Some(ProjectedVolumeSource {
            default_mode: Some(0o440),
            sources: Some(
                models
                    .iter()
                    .map(|model| VolumeProjection {
                        secret: Some(SecretProjection {
                            name: format!("conn-{}", model.connection),
                            // An administrator may name a connection before its Secret is
                            // synced; the file is then absent and the probe says so, instead
                            // of the pod never starting.
                            optional: Some(true),
                            items: Some(vec![KeyToPath {
                                key: model.key.clone(),
                                path: format!("{}/key", model.endpoint),
                                ..KeyToPath::default()
                            }]),
                        }),
                        ..VolumeProjection::default()
                    })
                    .collect(),
            ),
            ..ProjectedVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// Project the `accessKeyId` and `secretAccessKey` of every external volume's connection
/// Secret `conn-<connection>` at `<mount>/<connection>/{accessKeyId,secretAccessKey}`.
pub fn volume_keys_volume(volume_keys: &[VolumeKey]) -> Volume {
    Volume {
        name: VOLUME_KEYS_VOLUME.into(),
        projected: Some(ProjectedVolumeSource {
            default_mode: Some(0o440),
            sources: Some(
                volume_keys
                    .iter()
                    .map(|key| VolumeProjection {
                        secret: Some(SecretProjection {
                            name: format!("conn-{}", key.connection),
                            // An administrator may name a connection before its Secret is
                            // synced; the file is then absent instead of the pod never starting.
                            optional: Some(true),
                            items: Some(vec![
                                KeyToPath {
                                    key: "accessKeyId".into(),
                                    path: format!("{}/accessKeyId", key.connection),
                                    ..KeyToPath::default()
                                },
                                KeyToPath {
                                    key: "secretAccessKey".into(),
                                    path: format!("{}/secretAccessKey", key.connection),
                                    ..KeyToPath::default()
                                },
                            ]),
                        }),
                        ..VolumeProjection::default()
                    })
                    .collect(),
            ),
            ..ProjectedVolumeSource::default()
        }),
        ..Volume::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::collections::BTreeSet;

    /// Every (apiGroup, resource, verb) that Nova may use. 56 entries: the list that
    /// `platform/scripts/check-nova-rbac-parity.sh` compares with the manifest, the chart and
    /// this array (stardelt/stardelt#2509).
    const GRANTED: [(&str, &str, &str); 56] = [
        ("apps", "deployments", "get"),
        ("apps", "deployments", "list"),
        ("apps", "statefulsets", "get"),
        ("apps", "statefulsets", "list"),
        ("stardelt.io", "connections", "create"),
        ("stardelt.io", "connections", "delete"),
        ("stardelt.io", "connections", "get"),
        ("stardelt.io", "connections", "list"),
        ("stardelt.io", "connections", "patch"),
        ("stardelt.io", "shares", "get"),
        ("stardelt.io", "shares", "list"),
        ("stardelt.io", "recipients", "get"),
        ("stardelt.io", "recipients", "list"),
        ("stardelt.io", "pipelines", "create"),
        ("stardelt.io", "pipelines", "delete"),
        ("stardelt.io", "pipelines", "get"),
        ("stardelt.io", "pipelines", "list"),
        ("stardelt.io", "pipelines", "update"),
        ("stardelt.io", "pipelines", "watch"),
        ("stardelt.io", "serviceprincipals", "get"),
        ("stardelt.io", "serviceprincipals", "list"),
        ("stardelt.io", "serviceprincipals", "create"),
        ("stardelt.io", "streamapps", "create"),
        ("stardelt.io", "streamapps", "delete"),
        ("stardelt.io", "streamapps", "get"),
        ("stardelt.io", "streamapps", "list"),
        ("stardelt.io", "streamapps", "patch"),
        ("stardelt.io", "sparkclusters", "create"),
        ("stardelt.io", "sparkclusters", "delete"),
        ("stardelt.io", "sparkclusters", "get"),
        ("stardelt.io", "sparkclusters", "list"),
        ("stardelt.io", "sparkclusters", "patch"),
        ("stardelt.io", "sparkclusters", "update"),
        ("stardelt.io", "catalogs", "get"),
        ("stardelt.io", "catalogs", "list"),
        ("stardelt.io", "catalogs", "patch"),
        ("stardelt.io", "catalogs", "create"),
        ("stardelt.io", "volumes", "get"),
        ("stardelt.io", "volumes", "list"),
        ("stardelt.io", "sqlwarehouses", "get"),
        ("stardelt.io", "sqlwarehouses", "list"),
        ("stardelt.io", "sqlwarehouses", "patch"),
        ("stardelt.io", "modelendpoints", "get"),
        ("stardelt.io", "modelendpoints", "list"),
        ("stardelt.io", "modelendpoints", "watch"),
        ("stardelt.io", "modelendpoints/status", "patch"),
        ("stardelt.io", "agentpods", "get"),
        ("", "configmaps", "get"),
        ("", "configmaps", "list"),
        ("stardelt.io", "deploystages", "get"),
        ("stardelt.io", "deploystages", "list"),
        ("stardelt.io", "agentpods", "list"),
        ("stardelt.io", "agentpods", "create"),
        ("stardelt.io", "agentpods", "delete"),
        ("stardelt.io", "agentpods", "patch"),
        ("stardelt.io", "agentpods/status", "patch"),
    ];

    fn granted() -> BTreeSet<(String, String, String)> {
        let mut pairs = BTreeSet::new();
        for role in roles("stardelt") {
            for rule in role.rules.unwrap_or_default() {
                for group in rule.api_groups.unwrap_or_default() {
                    for resource in rule.resources.clone().unwrap_or_default() {
                        for verb in &rule.verbs {
                            pairs.insert((group.clone(), resource.clone(), verb.clone()));
                        }
                    }
                }
            }
        }
        pairs
    }

    #[test]
    fn the_session_secret_has_one_generated_key_and_no_fixed_value() {
        assert_eq!(SESSION.name, "stardelt-nova-session");
        assert!(SESSION.fixed.is_empty());
        assert_eq!(SESSION.key_names(), ["session"]);
    }

    #[test]
    fn nova_may_do_exactly_what_the_platform_grants() {
        let expected: BTreeSet<(String, String, String)> = GRANTED
            .iter()
            .map(|(g, r, v)| (g.to_string(), r.to_string(), v.to_string()))
            .collect();
        assert_eq!(granted(), expected);
    }

    #[test]
    fn no_permission_is_a_wildcard_or_reaches_secrets() {
        for (_, resource, verb) in granted() {
            assert_ne!(resource, "*");
            assert_ne!(verb, "*");
            assert!(!resource.contains("secrets"), "{resource}");
        }
    }

    #[test]
    fn the_roles_have_the_platform_names() {
        let names: Vec<_> = roles("stardelt")
            .iter()
            .map(|r| r.metadata.name.clone().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "nova-workload-reader",
                "nova-connections",
                "nova-sharing",
                "nova-pipelines",
                "nova-agent",
                "nova-agentpods"
            ]
        );
    }

    #[test]
    fn every_role_is_bound_to_the_nova_service_account_in_its_namespace() {
        let bindings = role_bindings("lab");
        assert_eq!(bindings.len(), 6);
        for binding in bindings {
            assert_eq!(binding.metadata.namespace.as_deref(), Some("lab"));
            assert_eq!(binding.role_ref.kind, "Role");
            assert_eq!(
                binding.role_ref.api_group.as_deref(),
                Some("rbac.authorization.k8s.io")
            );
            assert_eq!(
                binding.metadata.name.as_deref(),
                Some(binding.role_ref.name.as_str())
            );
            let subjects = binding.subjects.expect("subjects");
            assert_eq!(subjects.len(), 1);
            assert_eq!(subjects[0].kind, "ServiceAccount");
            assert_eq!(subjects[0].name, "nova");
            assert_eq!(subjects[0].namespace.as_deref(), Some("lab"));
        }
        for role in roles("lab") {
            assert_eq!(role.metadata.namespace.as_deref(), Some("lab"));
        }
    }

    #[test]
    fn the_token_reviewer_grants_exactly_one_verb() {
        let role = token_reviewer("stardelt");
        assert_eq!(
            role.metadata.name.as_deref(),
            Some("nova-agent-token-reviewer-stardelt")
        );
        assert_eq!(
            role.metadata.namespace, None,
            "a ClusterRole has no namespace"
        );
        let rules = role.rules.expect("rules");
        assert_eq!(rules.len(), 1);
        assert_eq!(
            rules[0].api_groups.as_deref(),
            Some(&["authentication.k8s.io".to_string()][..])
        );
        assert_eq!(
            rules[0].resources.as_deref(),
            Some(&["tokenreviews".to_string()][..])
        );
        assert_eq!(rules[0].verbs, vec!["create".to_string()]);
        let binding = token_reviewer_binding("stardelt");
        assert_eq!(binding.role_ref.kind, "ClusterRole");
        assert_eq!(
            binding.subjects.expect("subjects")[0].namespace.as_deref(),
            Some("stardelt")
        );
    }

    #[test]
    fn the_service_account_carries_the_platform_labels() {
        let account = service_account("stardelt");
        assert_eq!(account.metadata.name.as_deref(), Some("nova"));
        assert_eq!(account.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = account.metadata.labels.expect("labels");
        assert_eq!(labels["app.kubernetes.io/name"], "nova");
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
    }

    #[test]
    fn the_service_has_the_user_port_and_the_internal_collector_port() {
        let service = service("stardelt");
        assert_eq!(service.metadata.name.as_deref(), Some("nova"));
        let spec = service.spec.expect("spec");
        assert_eq!(spec.type_.as_deref(), Some("ClusterIP"));
        assert_eq!(
            spec.selector.expect("selector")["app.kubernetes.io/name"],
            "nova"
        );
        let ports: Vec<_> = spec
            .ports
            .expect("ports")
            .into_iter()
            .map(|p| (p.name.unwrap(), p.port, p.target_port.unwrap()))
            .collect();
        assert_eq!(
            ports,
            [
                ("http".to_string(), 8080, IntOrString::String("http".into())),
                (
                    "internal".to_string(),
                    8081,
                    IntOrString::String("internal".into())
                ),
            ]
        );
    }

    const IMAGE: &str = "ghcr.io/stardelt/nova:dev@sha256:0000000000000000000000000000000000000000000000000000000000000000";

    #[test]
    fn the_nova_image_override_requires_a_pinned_digest_of_the_nova_repository() {
        let embedded = crate::provision::NOVA_IMAGE;
        let repo = crate::provision::NOVA_IMAGE_REPOSITORY;
        let pinned = "ghcr.io/stardelt/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let env = crate::provision::NOVA_IMAGE_OVERRIDE_ENV;
        assert_eq!(
            crate::provision::image_with_override(env, None, embedded, repo),
            embedded
        );
        assert_eq!(
            crate::provision::image_with_override(env, Some(""), embedded, repo),
            embedded
        );
        assert_eq!(
            crate::provision::image_with_override(env, Some(pinned), embedded, repo),
            pinned
        );
        assert_eq!(image_with(|_| Some(pinned.to_string())), pinned);
        assert_eq!(image_with(|_| None), embedded);
        for rejected in [
            "ghcr.io/stardelt/nova:latest",
            "ghcr.io/stardelt/nova:dev",
            "ghcr.io/stardelt/nova:dev@sha256:1234",
            "ghcr.io/stardelt/nova:dev@sha256:GGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGGG",
            "docker.io/attacker/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        ] {
            assert_eq!(
                crate::provision::image_with_override(env, Some(rejected), embedded, repo),
                embedded,
                "{rejected} must be rejected"
            );
        }
        assert!(embedded.contains("@sha256:"));
    }

    fn container_of(deployment: &Deployment) -> Container {
        let pod = deployment.spec.clone().template.spec.expect("pod");
        assert_eq!(pod.containers.len(), 1);
        pod.containers[0].clone()
    }

    fn env_of(deployment: &Deployment) -> Vec<EnvVar> {
        container_of(deployment).env.expect("env")
    }

    fn named(env: &[EnvVar], name: &str) -> EnvVar {
        env.iter()
            .find(|e| e.name == name)
            .unwrap_or_else(|| panic!("no variable {name}"))
            .clone()
    }

    #[test]
    fn the_deployment_runs_the_given_image_as_the_nova_service_account() {
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        );
        assert_eq!(deployment.metadata.name.as_deref(), Some("nova"));
        assert_eq!(deployment.metadata.namespace.as_deref(), Some("stardelt"));
        let spec = deployment.spec.clone();
        assert_eq!(spec.replicas, Some(1));
        let pod = spec.template.spec.expect("pod");
        assert_eq!(pod.service_account_name.as_deref(), Some("nova"));
        let container = &pod.containers[0];
        assert_eq!(container.name, "nova");
        assert_eq!(container.image.as_deref(), Some(IMAGE));
        assert_eq!(container.image_pull_policy.as_deref(), Some("IfNotPresent"));
        // The selector matches the pod labels, and the Service selects the same pods.
        let selector = spec.selector.match_labels.expect("selector");
        let labels = spec
            .template
            .metadata
            .expect("pod metadata")
            .labels
            .expect("pod labels");
        for (key, value) in &selector {
            assert_eq!(labels.get(key), Some(value));
        }
        assert_eq!(selector, name_selector());
        // The pod carries the reserved label; the selector (immutable on a live Deployment) does not.
        assert_eq!(labels.get(POD_LABEL).map(String::as_str), Some("true"));
        assert!(!selector.contains_key(POD_LABEL));
    }

    #[test]
    fn the_pod_is_locked_down() {
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        );
        let pod = deployment.spec.clone().template.spec.expect("pod");
        let pod_security = pod.security_context.expect("pod security");
        assert_eq!(pod_security.run_as_non_root, Some(true));
        assert_eq!(pod_security.run_as_user, Some(65532));
        assert_eq!(pod_security.run_as_group, Some(65532));
        assert_eq!(
            pod_security.seccomp_profile.expect("seccomp").type_,
            "RuntimeDefault"
        );
        let security = container_of(&deployment)
            .security_context
            .expect("security");
        assert_eq!(security.allow_privilege_escalation, Some(false));
        assert_eq!(security.read_only_root_filesystem, Some(true));
        assert_eq!(
            security.capabilities.expect("caps").drop,
            Some(vec!["ALL".to_string()])
        );
    }

    #[test]
    fn no_model_endpoint_means_no_volume() {
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        );
        let pod = deployment.spec.clone().template.spec.expect("pod");
        assert!(pod.volumes.is_none());
        assert!(pod.containers[0].volume_mounts.is_none());
    }

    #[test]
    fn a_model_key_is_projected_under_its_endpoint() {
        let models = [ModelKey {
            endpoint: "default".into(),
            connection: "llm-key".into(),
            key: "api-key".into(),
        }];
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &models,
            &[],
            Default::default(),
        );
        let pod = deployment.spec.clone().template.spec.expect("pod");
        let volumes = pod.volumes.expect("volumes");
        assert_eq!(volumes[0].name, "model-keys");
        let projected = volumes[0].projected.clone().expect("projected");
        assert_eq!(projected.default_mode, Some(0o440));
        let sources = projected.sources.expect("sources");
        let secret = sources[0].secret.clone().expect("secret");
        assert_eq!(secret.name, "conn-llm-key");
        assert_eq!(secret.optional, Some(true));
        let items = secret.items.expect("items");
        assert_eq!(items[0].key, "api-key");
        assert_eq!(items[0].path, "default/key");
        let mounts = pod.containers[0].volume_mounts.clone().expect("mounts");
        assert_eq!(mounts[0].mount_path, MODEL_KEYS_PATH);
        assert_eq!(mounts[0].read_only, Some(true));
        let pod_security = pod.security_context.expect("pod security");
        assert_eq!(pod_security.fs_group, Some(65532));
    }

    #[test]
    fn a_volume_key_is_projected_under_its_connection() {
        let volume_keys = [VolumeKey {
            connection: "raw-s3".into(),
        }];
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &volume_keys,
            Default::default(),
        );
        let pod = deployment.spec.clone().template.spec.expect("pod");
        let volumes = pod.volumes.expect("volumes");
        assert_eq!(volumes.len(), 1);
        assert_eq!(volumes[0].name, "volume-keys");
        let projected = volumes[0].projected.clone().expect("projected");
        assert_eq!(projected.default_mode, Some(0o440));
        let sources = projected.sources.expect("sources");
        assert_eq!(sources.len(), 1);
        let secret = sources[0].secret.clone().expect("secret");
        assert_eq!(secret.name, "conn-raw-s3");
        assert_eq!(secret.optional, Some(true));
        let items = secret.items.expect("items");
        assert_eq!(items[0].key, "accessKeyId");
        assert_eq!(items[0].path, "raw-s3/accessKeyId");
        assert_eq!(items[1].key, "secretAccessKey");
        assert_eq!(items[1].path, "raw-s3/secretAccessKey");
        let mounts = pod.containers[0].volume_mounts.clone().expect("mounts");
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].name, "volume-keys");
        assert_eq!(mounts[0].mount_path, VOLUME_KEYS_PATH);
        assert_eq!(mounts[0].read_only, Some(true));
    }

    #[test]
    fn model_and_volume_keys_share_one_volume_mount_list() {
        let models = [ModelKey {
            endpoint: "default".into(),
            connection: "llm-key".into(),
            key: "api-key".into(),
        }];
        let volume_keys = [VolumeKey {
            connection: "raw-s3".into(),
        }];
        let deployment = deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &models,
            &volume_keys,
            Default::default(),
        );
        let pod = deployment.spec.clone().template.spec.expect("pod");
        let names: Vec<_> = pod
            .volumes
            .expect("volumes")
            .into_iter()
            .map(|v| v.name)
            .collect();
        assert_eq!(names, ["model-keys", "volume-keys"]);
        let mounts = pod.containers[0].volume_mounts.clone().expect("mounts");
        assert_eq!(mounts.len(), 2);
        assert_eq!(mounts[0].name, "model-keys");
        assert_eq!(mounts[1].name, "volume-keys");
    }

    #[test]
    fn the_container_ports_are_the_ones_the_service_targets() {
        let container = container_of(&deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let ports: Vec<_> = container
            .ports
            .expect("ports")
            .into_iter()
            .map(|p| (p.name.unwrap(), p.container_port))
            .collect();
        assert_eq!(
            ports,
            [("http".to_string(), 8080), ("internal".to_string(), 8081)]
        );
        let probe = container
            .readiness_probe
            .expect("probe")
            .http_get
            .expect("get");
        assert_eq!(probe.path.as_deref(), Some("/api/health"));
        assert_eq!(probe.port, IntOrString::String("http".into()));
    }

    #[test]
    fn the_environment_is_exactly_the_core_set() {
        let env = env_of(&deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let names: Vec<&str> = env.iter().map(|e| e.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "NOVA_TRINO_URL",
                "NOVA_TRINO_CA_PEM",
                "NOVA_LAKEKEEPER_URL",
                "NOVA_WAREHOUSE_NAME",
                "NOVA_DEV_USER",
                "NOVA_DEFAULT_THEME",
                "NOVA_AUTH_MODE",
                "NOVA_PUBLIC_URL",
                "NOVA_OIDC_ISSUER",
                "NOVA_OIDC_CLIENT_ID",
                "NOVA_OIDC_CLIENT_SECRET",
                "NOVA_SESSION_SECRET",
                "NOVA_OIDC_ADMIN_GROUP",
                "NOVA_CPU_HOUR_PRICE",
                "NOVA_CPU_HOUR_CURRENCY",
                "NOVA_S3_URL",
                "NOVA_S3_ACCESS_KEY",
                "NOVA_S3_SECRET_KEY",
                "NOVA_S3_NOTEBOOK_BUCKET",
                "NOVA_FORWARD_IDENTITY",
                "POD_NAMESPACE",
                "NOVA_DATABASE_URL",
                "NOVA_INTERNAL_ADDR",
                "NOVA_EVENTS_TOKEN",
                "NOVA_JUPYTERHUB_API_URL",
                "NOVA_JUPYTERHUB_API_TOKEN",
                "NOVA_WORKSPACE_IDLE_SECONDS",
                "RUST_LOG",
                "NOVA_SUPERSET_PASSWORD",
            ]
        );
    }

    #[test]
    fn only_the_state_store_and_the_object_store_keys_are_required() {
        let env = env_of(&deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let mut required = Vec::new();
        for var in &env {
            let Some(source) = &var.value_from else {
                continue;
            };
            let optional = source
                .secret_key_ref
                .as_ref()
                .map(|s| s.optional)
                .or_else(|| source.config_map_key_ref.as_ref().map(|c| c.optional));
            if optional == Some(Some(false)) {
                required.push(var.name.as_str());
            }
        }
        assert_eq!(
            required,
            [
                "NOVA_S3_ACCESS_KEY",
                "NOVA_S3_SECRET_KEY",
                "NOVA_DATABASE_URL"
            ]
        );
    }

    #[test]
    fn the_secrets_are_read_from_the_names_the_platform_uses() {
        let env = env_of(&deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let secret = |name: &str| {
            let selector = named(&env, name)
                .value_from
                .and_then(|s| s.secret_key_ref)
                .unwrap_or_else(|| panic!("{name} is not a Secret reference"));
            (selector.name, selector.key)
        };
        assert_eq!(
            secret("NOVA_DATABASE_URL"),
            ("nova-pg-app".to_string(), "uri".to_string())
        );
        assert_eq!(
            secret("NOVA_OIDC_CLIENT_SECRET"),
            ("stardelt-oidc-clients".to_string(), "nova".to_string())
        );
        assert_eq!(
            secret("NOVA_SESSION_SECRET"),
            ("stardelt-nova-session".to_string(), "session".to_string())
        );
        assert_eq!(
            secret("NOVA_S3_ACCESS_KEY"),
            ("stardelt-s3-creds".to_string(), "access-key".to_string())
        );
        assert_eq!(
            secret("NOVA_S3_SECRET_KEY"),
            ("stardelt-s3-creds".to_string(), "secret-key".to_string())
        );
        assert_eq!(
            secret("NOVA_SUPERSET_PASSWORD"),
            ("superset-nova".to_string(), "password".to_string()),
            "the dashboard-bundle service user reads the Secret app-secrets.sh writes"
        );
        let config = |name: &str| {
            let selector = named(&env, name)
                .value_from
                .and_then(|s| s.config_map_key_ref)
                .unwrap_or_else(|| panic!("{name} is not a ConfigMap reference"));
            (selector.name, selector.key)
        };
        for (name, key) in [
            ("NOVA_AUTH_MODE", "authMode"),
            ("NOVA_PUBLIC_URL", "publicUrl"),
            ("NOVA_OIDC_ISSUER", "issuerUrl"),
            ("NOVA_OIDC_ADMIN_GROUP", "adminGroup"),
            ("NOVA_TRINO_URL", "trinoUrl"),
        ] {
            assert_eq!(
                config(name),
                ("stardelt-identity".to_string(), key.to_string())
            );
        }
    }

    #[test]
    fn the_addresses_follow_the_namespace() {
        let env = env_of(&deployment(
            "lab",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let value = |name: &str| named(&env, name).value.expect(name);
        assert_eq!(
            value("NOVA_LAKEKEEPER_URL"),
            "http://lakekeeper.lab.svc.cluster.local:8181"
        );
        assert_eq!(
            value("NOVA_S3_URL"),
            "http://seaweedfs-s3.lab.svc.cluster.local:8333"
        );
        assert_eq!(value("NOVA_WAREHOUSE_NAME"), "warehouse");
        assert_eq!(value("NOVA_S3_NOTEBOOK_BUCKET"), "notebooks");
        assert_eq!(value("NOVA_INTERNAL_ADDR"), "0.0.0.0:8081");
        assert_eq!(value("NOVA_FORWARD_IDENTITY"), "1");
    }

    #[test]
    fn the_base_domain_is_set_only_when_given() {
        let without = env_of(&deployment(
            "stardelt",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        assert!(without.iter().all(|e| e.name != "NOVA_BASE_DOMAIN"));
        let with = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(
            named(&with, "NOVA_BASE_DOMAIN").value.as_deref(),
            Some("data.example.com")
        );
        assert_eq!(with.len(), without.len() + 1);
    }

    #[test]
    fn mcp_env_is_rendered_only_when_enabled() {
        let off = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        assert!(!off.iter().any(|e| e.name.starts_with("NOVA_MCP_")));

        let on = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec {
                enabled: true,
                audience: None,
                ..McpSpec::default()
            },
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(named(&on, "NOVA_MCP_ENABLED").value.as_deref(), Some("1"));
        assert_eq!(
            named(&on, "NOVA_MCP_AUDIENCE").value.as_deref(),
            Some("https://data.example.com/mcp")
        );

        let custom = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec {
                enabled: true,
                audience: Some("https://agents.example.com".into()),
                ..McpSpec::default()
            },
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(
            named(&custom, "NOVA_MCP_AUDIENCE").value.as_deref(),
            Some("https://agents.example.com")
        );

        let tuned = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec {
                enabled: true,
                max_rows: Some(500),
                query_timeout_seconds: Some(30),
                calls_per_minute: Some(120),
                writes_per_hour: Some(30),
                audit_retention_days: Some(90),
                ..McpSpec::default()
            },
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(
            named(&tuned, "NOVA_MCP_MAX_ROWS").value.as_deref(),
            Some("500")
        );
        assert_eq!(
            named(&tuned, "NOVA_MCP_QUERY_TIMEOUT_SECS")
                .value
                .as_deref(),
            Some("30")
        );
        assert!(!tuned.iter().any(|e| e.name == "NOVA_MCP_ALLOWED_CLIENTS"));
        assert!(!custom.iter().any(|e| e.name == "NOVA_MCP_CALLS_PER_MINUTE"));
        assert_eq!(
            named(&tuned, "NOVA_MCP_CALLS_PER_MINUTE").value.as_deref(),
            Some("120")
        );
        assert!(!custom.iter().any(|e| e.name == "NOVA_MCP_WRITES_PER_HOUR"));
        assert_eq!(
            named(&tuned, "NOVA_MCP_WRITES_PER_HOUR").value.as_deref(),
            Some("30")
        );
        assert!(
            !custom
                .iter()
                .any(|e| e.name == "NOVA_MCP_AUDIT_RETENTION_DAYS")
        );
        assert_eq!(
            named(&tuned, "NOVA_MCP_AUDIT_RETENTION_DAYS")
                .value
                .as_deref(),
            Some("90")
        );

        let limited = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec {
                enabled: true,
                allowed_clients: Some(vec!["stardelt-mcp".into(), "stardelt-cli".into()]),
                ..McpSpec::default()
            },
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(
            named(&limited, "NOVA_MCP_ALLOWED_CLIENTS").value.as_deref(),
            Some("stardelt-mcp,stardelt-cli")
        );

        let grouped = env_of(&deployment(
            "stardelt",
            IMAGE,
            Some("data.example.com"),
            false,
            &McpSpec {
                enabled: true,
                allowed_groups: Some(vec!["agents".into(), "data-eng".into()]),
                ..McpSpec::default()
            },
            &[],
            &[],
            Default::default(),
        ));
        assert_eq!(
            named(&grouped, "NOVA_MCP_ALLOWED_GROUPS").value.as_deref(),
            Some("agents,data-eng")
        );
        assert!(!custom.iter().any(|e| e.name == "NOVA_MCP_ALLOWED_GROUPS"));
    }

    #[test]
    fn with_the_pipelines_pillar_nova_gets_the_airflow_address_user_and_password() {
        let without = env_of(&deployment(
            "lab",
            IMAGE,
            None,
            false,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        assert!(without.iter().all(|e| !e.name.starts_with("NOVA_AIRFLOW")));
        let env = env_of(&deployment(
            "lab",
            IMAGE,
            None,
            true,
            &McpSpec::default(),
            &[],
            &[],
            Default::default(),
        ));
        let added: Vec<&str> = env
            .iter()
            .map(|e| e.name.as_str())
            .filter(|name| name.starts_with("NOVA_AIRFLOW"))
            .collect();
        assert_eq!(
            added,
            [
                "NOVA_AIRFLOW_URL",
                "NOVA_AIRFLOW_USER",
                "NOVA_AIRFLOW_PASSWORD"
            ]
        );
        assert_eq!(env.len(), without.len() + 3);
        assert_eq!(
            named(&env, "NOVA_AIRFLOW_URL").value.as_deref(),
            Some("http://airflow-api-server:8080")
        );
        assert_eq!(
            named(&env, "NOVA_AIRFLOW_USER").value.as_deref(),
            Some("nova-api")
        );
        let password = named(&env, "NOVA_AIRFLOW_PASSWORD")
            .value_from
            .and_then(|s| s.secret_key_ref)
            .expect("a Secret reference");
        assert_eq!(password.name, "airflow-nova-api");
        assert_eq!(password.key, "password");
        assert_eq!(
            password.optional,
            Some(false),
            "a missing password keeps the pod from starting instead of running without it"
        );
    }

    #[test]
    fn the_pod_label_policies_match_the_manifest() {
        let text = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../..",
            "/platform/manifests/nova-deployment.yaml"
        ));
        let mut policies = std::collections::BTreeMap::new();
        let mut bindings = std::collections::BTreeMap::new();
        for document in serde_yaml::Deserializer::from_str(text) {
            let value: serde_json::Value =
                serde_json::Value::deserialize(document).expect("a YAML document");
            let kind = value.get("kind").and_then(serde_json::Value::as_str);
            let name = value
                .get("metadata")
                .and_then(|m| m.get("name"))
                .and_then(serde_json::Value::as_str);
            match (kind, name) {
                (Some("ValidatingAdmissionPolicy"), Some(n))
                    if n == "nova-pod-label-pods" || n == "nova-pod-label-replicasets" =>
                {
                    let spec = value.get("spec").cloned().expect("spec");
                    policies.insert(n.to_string(), spec);
                }
                (Some("ValidatingAdmissionPolicyBinding"), Some(n))
                    if n == "nova-pod-label-pods" || n == "nova-pod-label-replicasets" =>
                {
                    let spec = value.get("spec").cloned().expect("spec");
                    bindings.insert(n.to_string(), spec);
                }
                _ => {}
            }
        }
        let pods_spec = serde_json::to_value(pod_label_policy().spec).expect("spec");
        let replicasets_spec = serde_json::to_value(replica_set_label_policy().spec).expect("spec");
        assert_eq!(policies.get("nova-pod-label-pods").unwrap(), &pods_spec);
        assert_eq!(
            policies.get("nova-pod-label-replicasets").unwrap(),
            &replicasets_spec
        );
        let pods_binding_spec =
            serde_json::to_value(pod_label_binding("stardelt").spec).expect("spec");
        let replicasets_binding_spec =
            serde_json::to_value(replica_set_label_binding("stardelt").spec).expect("spec");
        assert_eq!(
            bindings.get("nova-pod-label-pods").unwrap(),
            &pods_binding_spec
        );
        assert_eq!(
            bindings.get("nova-pod-label-replicasets").unwrap(),
            &replicasets_binding_spec
        );
    }

    #[test]
    fn the_pod_label_bindings_are_per_namespace() {
        let b = pod_label_binding("data");
        assert_eq!(b.metadata.name.as_deref(), Some("nova-pod-label-pods-data"));
        assert_eq!(b.spec.policy_name, "nova-pod-label-pods");
        let sel = b
            .spec
            .match_resources
            .as_ref()
            .and_then(|m| m.namespace_selector.as_ref())
            .and_then(|s| s.match_labels.as_ref())
            .and_then(|m| m.get("kubernetes.io/metadata.name"))
            .cloned();
        assert_eq!(sel, Some("data".to_string()));

        let b = replica_set_label_binding("data");
        assert_eq!(
            b.metadata.name.as_deref(),
            Some("nova-pod-label-replicasets-data")
        );
        assert_eq!(b.spec.policy_name, "nova-pod-label-replicasets");
        let sel = b
            .spec
            .match_resources
            .as_ref()
            .and_then(|m| m.namespace_selector.as_ref())
            .and_then(|s| s.match_labels.as_ref())
            .and_then(|m| m.get("kubernetes.io/metadata.name"))
            .cloned();
        assert_eq!(sel, Some("data".to_string()));
    }
}
