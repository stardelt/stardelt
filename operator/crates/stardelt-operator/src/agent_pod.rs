//! The `AgentPod` envelope (#2384 slice 2): one `AgentPod` renders into a ServiceAccount with no
//! RBAC, a Pod that carries a projected Kubernetes token whose audience is Nova's and runs the
//! harness's HTTP door, a ClusterIP Service that gives that door the name Nova dials
//! (`agent-<name>.<namespace>.svc.cluster.local:8080`), and a NetworkPolicy that lets the pod
//! reach Nova and nothing else and lets only Nova reach the pod. The controller also
//! owns the idle stop: a pod nobody used for `spec.idleStopMinutes` is deleted, and a stopped
//! `AgentPod` stays stopped until Nova deletes and recreates it (slice 3).
//!
//! The pod never holds a person's token: its identity is the projected `nova-agent` token, which
//! Nova verifies and maps back to `spec.owner`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::{
    Container, ContainerPort, EmptyDirVolumeSource, EnvVar, EnvVarSource, HTTPGetAction, Pod,
    PodSecurityContext, PodSpec, Probe, ProjectedVolumeSource, SeccompProfile, Secret,
    SecretKeySelector, SecurityContext, Service, ServiceAccount, ServiceAccountTokenProjection,
    ServicePort, ServiceSpec, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::api::networking::v1::{
    IPBlock, NetworkPolicy, NetworkPolicyEgressRule, NetworkPolicyIngressRule, NetworkPolicyPeer,
    NetworkPolicyPort, NetworkPolicySpec,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::ObjectMeta;
use kube::api::{DeleteParams, Patch, PatchParams, PostParams, Preconditions};
use kube::runtime::controller::Action;
use kube::{Api, Client, ResourceExt};
use serde_json::json;

use crate::controller::Context;
use crate::crd::AgentPod;

/// The audience of the token the pod carries to Nova: Nova's TokenReview accepts this audience
/// and nothing else for a pod it can see labelled as an agent pod.
pub const AGENT_TOKEN_AUDIENCE: &str = "nova-agent";
/// Where the kubelet projects the token inside the container.
pub const AGENT_TOKEN_MOUNT: &str = "/var/run/secrets/nova-agent";
/// The port `stardelt agent serve` listens on in the pod, and the only ingress port.
pub const AGENT_PORT: i32 = 8080;
/// The label that ties the Pod, the ServiceAccount and the NetworkPolicy to their `AgentPod`.
pub const AGENT_POD_LABEL: &str = "stardelt.io/agent-pod";
/// The annotation that names the person the pod acts as. An annotation, not a label: a label
/// value stops at 63 characters and `spec.owner` allows 128.
pub const AGENT_OF_ANNOTATION: &str = "stardelt.io/agent-of";
/// The annotation Nova writes on the `AgentPod` with the credential its pod's door requires
/// (#2384 hardening). Nova generates it when it creates the resource, this controller mounts it
/// into the Pod, and Nova sends it as `Authorization: Bearer …`.
pub const DOOR_TOKEN_ANNOTATION: &str = "stardelt.io/door-token";
/// The key of the `Secret` entry that carries the door token.
pub const DOOR_SECRET_KEY: &str = "token";
/// The shortest door token a pod may start with. The token is 48 lower-case hex characters;
/// anything shorter means the producer changed and the pod should not start with it.
pub const DOOR_TOKEN_MIN_LEN: usize = 32;
/// Nova's Service name and port in the release namespace (`platform/chart/templates/nova.yaml`).
pub const NOVA_SERVICE_PORT: i32 = 8080;
/// The longest `AgentPod` name: the Pod and the ServiceAccount are `agent-<name>`, and a name is
/// at most 63 characters.
pub const AGENT_NAME_MAX: usize = 57;

fn owned_by(object: &mut ObjectMeta, pod: &AgentPod) {
    object.owner_references = Some(vec![OwnerReference {
        api_version: "stardelt.io/v1alpha1".into(),
        kind: "AgentPod".into(),
        name: pod.name_any(),
        uid: pod.metadata.uid.clone().unwrap_or_default(),
        controller: Some(true),
        block_owner_deletion: Some(true),
    }]);
}

/// Whether the Pod found under the rendered name is the one this `AgentPod` may use: the UID the
/// operator recorded when it created that Pod. `ownerReferences` cannot prove creation — whoever
/// creates the Pod writes them, so a pod planted under the name carries any owner it likes. A UID
/// is minted by the API server, so `status.podUid` is the anchor: Nova binds the person's identity
/// to it (#2488), and a pod that merely took the name has another one and is refused.
fn recorded_pod(recorded_uid: Option<&str>, live: &Pod) -> bool {
    match (recorded_uid, live.metadata.uid.as_deref()) {
        (Some(recorded), Some(uid)) => !recorded.is_empty() && recorded == uid,
        _ => false,
    }
}

/// What the Pod under the rendered name is, before this pass writes anything (#2529).
#[derive(Debug, PartialEq, Eq)]
enum PodState {
    /// No Pod and no recorded UID: create one and record it.
    Absent,
    /// A recorded UID and no Pod behind it: the idle stop's status write was lost, or somebody
    /// deleted the Pod. `Stopped`, never a new Pod: Nova starts a stopped pod by deleting and
    /// recreating the resource, and a restart here would only repeat the idle clock.
    Stopped,
    /// A Pod exists and no UID is recorded: this operator's own create whose process died before
    /// the status write, or a Pod somebody else made. Replace it; never adopt it.
    Unrecorded,
    /// The Pod whose UID this `AgentPod` recorded: keep it, or replace it on a spec change.
    Recorded,
    /// A Pod exists whose UID differs from the recorded one: refuse it and touch nothing.
    Foreign,
}

fn pod_state(recorded_uid: Option<&str>, live: Option<&Pod>) -> PodState {
    match (recorded_uid, live) {
        (Some(_), None) => PodState::Stopped,
        (None, None) => PodState::Absent,
        (None, Some(_)) => PodState::Unrecorded,
        (Some(recorded), Some(live)) => {
            if recorded_pod(Some(recorded), live) {
                PodState::Recorded
            } else {
                PodState::Foreign
            }
        }
    }
}

/// The container image a Pod runs: the one field of a Pod that changes in place.
fn image_of(pod: &Pod) -> Option<&str> {
    pod.spec.as_ref()?.containers.first()?.image.as_deref()
}

/// The labels every rendered object carries.
fn labels(pod: &AgentPod) -> BTreeMap<String, String> {
    BTreeMap::from([
        (AGENT_POD_LABEL.to_string(), pod.name_any()),
        (
            "app.kubernetes.io/part-of".to_string(),
            "stardelt".to_string(),
        ),
    ])
}

fn meta(pod: &AgentPod, namespace: &str) -> ObjectMeta {
    let mut object = ObjectMeta {
        name: Some(format!("agent-{}", pod.name_any())),
        namespace: Some(namespace.to_string()),
        labels: Some(labels(pod)),
        ..ObjectMeta::default()
    };
    owned_by(&mut object, pod);
    object
}

/// The ServiceAccount the pod runs as: no role, no role binding, and no token mounted by the
/// kubelet. Its only credential is the projected `nova-agent` token.
pub fn service_account(pod: &AgentPod, namespace: &str) -> ServiceAccount {
    ServiceAccount {
        metadata: meta(pod, namespace),
        automount_service_account_token: Some(false),
        ..ServiceAccount::default()
    }
}

/// The ClusterIP Service that gives the pod's door a stable name
/// (`agent-<name>.<namespace>.svc.cluster.local:8080`): Nova dials it, the NetworkPolicy decides
/// who may connect, and the pod's `/healthz` readiness probe decides whether it has endpoints.
pub fn service(pod: &AgentPod, namespace: &str) -> Service {
    Service {
        metadata: meta(pod, namespace),
        spec: Some(ServiceSpec {
            selector: Some(labels(pod)),
            ports: Some(vec![ServicePort {
                name: Some("agent".to_string()),
                port: AGENT_PORT,
                target_port: Some(IntOrString::Int(AGENT_PORT)),
                protocol: Some("TCP".to_string()),
                ..ServicePort::default()
            }]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

/// The Secret that carries the pod's door credential (#2384 hardening). Nova writes the token on
/// the `AgentPod`; this controller owns the Secret, so the value never reaches the Pod spec and
/// the API server's garbage collector deletes it with the `AgentPod`.
pub fn door_secret(pod: &AgentPod, namespace: &str, token: &str) -> Secret {
    let mut object = ObjectMeta {
        name: Some(format!("{}-door", pod.name_any())),
        namespace: Some(namespace.to_string()),
        labels: Some(labels(pod)),
        ..ObjectMeta::default()
    };
    owned_by(&mut object, pod);
    Secret {
        metadata: object,
        type_: Some("Opaque".into()),
        data: Some(BTreeMap::from([(
            DOOR_SECRET_KEY.to_string(),
            ByteString(token.as_bytes().to_vec()),
        )])),
        ..Secret::default()
    }
}

fn empty_dir(size: &str) -> Volume {
    Volume {
        empty_dir: Some(EmptyDirVolumeSource {
            medium: None,
            size_limit: Some(Quantity(size.to_string())),
            ..EmptyDirVolumeSource::default()
        }),
        ..Volume::default()
    }
}

/// A mount of a scratch volume (`read_only` false) or of the token (`read_only` true).
fn mount(name: &str, path: &str, read_only: bool) -> VolumeMount {
    VolumeMount {
        name: name.to_string(),
        mount_path: path.to_string(),
        read_only: Some(read_only),
        ..VolumeMount::default()
    }
}

fn env(name: &str, value: &str) -> EnvVar {
    EnvVar {
        name: name.to_string(),
        value: Some(value.to_string()),
        ..EnvVar::default()
    }
}

/// The Pod one `AgentPod` runs: a non-root, read-only container with the `nova-agent` token
/// projected into it and three writable scratch volumes. It runs the harness's HTTP door
/// (`stardelt agent serve`), with the `nova-agent` token projected into it and
/// `STARDELT_TOKEN_FILE` naming it; `the_pod_carries_a_nova_agent_token` pins the command so the
/// change is deliberate.
pub fn pod(pod: &AgentPod, namespace: &str) -> Pod {
    let mut object = meta(pod, namespace);
    object
        .annotations
        .get_or_insert_with(BTreeMap::new)
        .insert(AGENT_OF_ANNOTATION.to_string(), pod.spec.owner.clone());
    Pod {
        metadata: object,
        spec: Some(PodSpec {
            service_account_name: Some(format!("agent-{}", pod.name_any())),
            automount_service_account_token: Some(false),
            restart_policy: Some("Always".to_string()),
            security_context: Some(PodSecurityContext {
                run_as_non_root: Some(true),
                run_as_user: Some(65532),
                run_as_group: Some(65532),
                fs_group: Some(65532),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_string(),
                    ..SeccompProfile::default()
                }),
                ..PodSecurityContext::default()
            }),
            containers: vec![Container {
                name: "agent".to_string(),
                image: Some(pod.spec.image.clone()),
                ports: Some(vec![ContainerPort {
                    container_port: AGENT_PORT,
                    name: Some("agent".to_string()),
                    protocol: Some("TCP".to_string()),
                    ..ContainerPort::default()
                }]),
                command: Some(vec![
                    "stardelt".to_string(),
                    "agent".to_string(),
                    "serve".to_string(),
                    "--bind".to_string(),
                    "0.0.0.0".to_string(),
                ]),
                security_context: Some(SecurityContext {
                    allow_privilege_escalation: Some(false),
                    read_only_root_filesystem: Some(true),
                    run_as_non_root: Some(true),
                    capabilities: Some(k8s_openapi::api::core::v1::Capabilities {
                        drop: Some(vec!["ALL".to_string()]),
                        add: None,
                    }),
                    ..SecurityContext::default()
                }),
                resources: Some(k8s_openapi::api::core::v1::ResourceRequirements {
                    requests: Some(BTreeMap::from([
                        ("cpu".to_string(), Quantity("100m".to_string())),
                        ("memory".to_string(), Quantity("256Mi".to_string())),
                    ])),
                    limits: Some(BTreeMap::from([
                        ("cpu".to_string(), Quantity("2".to_string())),
                        ("memory".to_string(), Quantity("2Gi".to_string())),
                    ])),
                    ..k8s_openapi::api::core::v1::ResourceRequirements::default()
                }),
                readiness_probe: Some(Probe {
                    http_get: Some(HTTPGetAction {
                        path: Some("/healthz".to_string()),
                        port: IntOrString::Int(AGENT_PORT),
                        ..HTTPGetAction::default()
                    }),
                    period_seconds: Some(10),
                    ..Probe::default()
                }),
                env: Some(vec![
                    env(
                        "STARDELT_NOVA_URL",
                        &format!("http://nova.{namespace}.svc.cluster.local:{NOVA_SERVICE_PORT}"),
                    ),
                    env("STARDELT_AGENT_ENDPOINT", &pod.spec.model_endpoint),
                    env("STARDELT_TOKEN_FILE", &format!("{AGENT_TOKEN_MOUNT}/token")),
                    // A `secretKeyRef` and not a literal: the value stays out of the Pod spec
                    // and out of `kubectl describe pod`.
                    EnvVar {
                        name: "STARDELT_DOOR_TOKEN".into(),
                        value_from: Some(EnvVarSource {
                            secret_key_ref: Some(SecretKeySelector {
                                name: format!("{}-door", pod.name_any()),
                                key: DOOR_SECRET_KEY.into(),
                                optional: Some(false),
                            }),
                            ..EnvVarSource::default()
                        }),
                        ..EnvVar::default()
                    },
                ]),
                volume_mounts: Some(vec![
                    mount("work", "/work", false),
                    mount("home", "/home/agent", false),
                    mount("tmp", "/tmp", false),
                    mount("nova-agent-token", AGENT_TOKEN_MOUNT, true),
                ]),
                ..Container::default()
            }],
            volumes: Some(vec![
                Volume {
                    name: "work".to_string(),
                    ..empty_dir("512Mi")
                },
                Volume {
                    name: "home".to_string(),
                    ..empty_dir("512Mi")
                },
                Volume {
                    name: "tmp".to_string(),
                    ..empty_dir("64Mi")
                },
                Volume {
                    name: "nova-agent-token".to_string(),
                    projected: Some(ProjectedVolumeSource {
                        default_mode: None,
                        sources: Some(vec![VolumeProjection {
                            service_account_token: Some(ServiceAccountTokenProjection {
                                audience: Some(AGENT_TOKEN_AUDIENCE.to_string()),
                                expiration_seconds: Some(600),
                                path: "token".to_string(),
                                ..ServiceAccountTokenProjection::default()
                            }),
                            ..VolumeProjection::default()
                        }]),
                        ..ProjectedVolumeSource::default()
                    }),
                    ..Volume::default()
                },
            ]),
            ..PodSpec::default()
        }),
        ..Pod::default()
    }
}

fn port(number: i32) -> NetworkPolicyPort {
    NetworkPolicyPort {
        port: Some(IntOrString::Int(number)),
        end_port: None,
        protocol: Some("TCP".into()),
    }
}

fn port_udp(number: i32) -> NetworkPolicyPort {
    NetworkPolicyPort {
        port: Some(IntOrString::Int(number)),
        end_port: None,
        protocol: Some("UDP".into()),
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

/// Egress from the agent pod: DNS and the pod carrying Nova's reserved label, nothing else. Ingress: that pod calls the door
/// (`AGENT_PORT`) and no other peer may reach it. The pod reaches data through Nova, so there is
/// no query engine, no object store and no internet rule.
pub fn network_policy(pod: &AgentPod, namespace: &str) -> NetworkPolicy {
    NetworkPolicy {
        metadata: meta(pod, namespace),
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(BTreeMap::from([(
                    AGENT_POD_LABEL.to_string(),
                    pod.name_any(),
                )])),
                match_expressions: None,
            }),
            policy_types: Some(vec!["Ingress".to_string(), "Egress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                // A pod that carries Nova's reserved label calls the door; no other peer in the cluster may reach it.
                from: Some(vec![NetworkPolicyPeer {
                    namespace_selector: Some(LabelSelector {
                        match_labels: Some(BTreeMap::from([(
                            "kubernetes.io/metadata.name".to_string(),
                            namespace.to_string(),
                        )])),
                        match_expressions: None,
                    }),
                    ..peer(&[(crate::nova::POD_LABEL, "true")])
                }]),
                ports: Some(vec![port(AGENT_PORT)]),
            }]),
            egress: Some(vec![
                // DNS: the cluster resolver in kube-system (the shape `pipeline_notebook_egress`
                // writes).
                NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        namespace_selector: Some(LabelSelector {
                            match_labels: Some(BTreeMap::from([(
                                "kubernetes.io/metadata.name".to_string(),
                                "kube-system".to_string(),
                            )])),
                            match_expressions: None,
                        }),
                        ..NetworkPolicyPeer::default()
                    }]),
                    ports: Some(vec![port(53), port_udp(53)]),
                },
                // A pod that carries Nova's reserved label, in this namespace: the pod's only peer.
                NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        namespace_selector: Some(LabelSelector {
                            match_labels: Some(BTreeMap::from([(
                                "kubernetes.io/metadata.name".to_string(),
                                namespace.to_string(),
                            )])),
                            match_expressions: None,
                        }),
                        ..peer(&[(crate::nova::POD_LABEL, "true")])
                    }]),
                    ports: Some(vec![port(NOVA_SERVICE_PORT)]),
                },
            ]),
        }),
    }
}

/// Stop the pod when nobody used it for `idle_stop_minutes`. `last_used_at` is the RFC 3339
/// heartbeat Nova writes on each call; a value that does not parse never stops a pod (an idle
/// stop must not run on a guess). `now` is `k8s_openapi::jiff::Timestamp`, as
/// `spark_cluster::idle_decision` takes it.
pub fn agent_idle_stop(
    last_used_at: Option<&str>,
    phase: &str,
    idle_minutes: i32,
    now: k8s_openapi::jiff::Timestamp,
) -> bool {
    // `Pending` counts: a pod whose image cannot be pulled or that waits on a node stays
    // `Pending` for ever, and the idle clock is the only bound it has (#2503). `Stopped` and
    // `Failed` are terminal here (`Failed` is the reconcile's own branch).
    if phase != "Running" && phase != "Pending" {
        return false;
    }
    let Some(last) =
        last_used_at.and_then(|value| value.parse::<k8s_openapi::jiff::Timestamp>().ok())
    else {
        return false;
    };
    now.as_second() - last.as_second() >= i64::from(idle_minutes) * 60
}

/// Why a `Failed` pod must be deleted and its `AgentPod` marked `Stopped`, if it must. The
/// controller cannot restore a `Failed` pod by re-applying the same template: it stays broken
/// for ever and holds the name and the scratch volumes (#2503). The message carries the
/// kubelet's own reason (`Evicted`, a node problem, …) so the person sees why. `None` for any
/// other phase, and for a pod that is not there.
pub fn failed_stop_message(live: Option<&Pod>) -> Option<String> {
    let status = live?.status.as_ref()?;
    if status.phase.as_deref() != Some("Failed") {
        return None;
    }
    let reason = status
        .reason
        .clone()
        .filter(|reason| !reason.trim().is_empty())
        .unwrap_or_else(|| "Failed".to_string());
    Some(
        match status
            .message
            .clone()
            .filter(|message| !message.trim().is_empty())
        {
            Some(message) => format!("stopped: the pod failed ({reason}): {message}"),
            None => format!("stopped: the pod failed ({reason})"),
        },
    )
}

/// The rules admission also enforces, plus the length the derived names need.
fn validate(pod: &AgentPod) -> Result<(), String> {
    let name = pod.name_any();
    if name.chars().count() > AGENT_NAME_MAX {
        return Err(
            "an AgentPod name is at most 57 characters: the pod and the ServiceAccount are named agent-<name> and a name is at most 63"
                .to_string(),
        );
    }
    pod.spec.validate()
}

/// `Running` when the pod is ready, `Failed` when its phase says so, `Pending` otherwise.
fn phase_of(live: Option<&Pod>) -> &'static str {
    let Some(live) = live else {
        return "Pending";
    };
    let status = live.status.as_ref();
    match status.and_then(|status| status.phase.as_deref()) {
        Some("Failed") => "Failed",
        Some("Running") => {
            let ready = status
                .and_then(|status| status.conditions.as_ref())
                .is_some_and(|conditions| {
                    conditions
                        .iter()
                        .any(|condition| condition.type_ == "Ready" && condition.status == "True")
                });
            if ready { "Running" } else { "Pending" }
        }
        _ => "Pending",
    }
}

/// Whether the idle stop already ended this pod.
fn already_stopped(pod: &AgentPod) -> bool {
    pod.status
        .as_ref()
        .is_some_and(|status| status.phase == "Stopped")
}

/// How long a `Stopped` `AgentPod` is kept before the operator deletes it (#3058). Nova starts a
/// stopped pod by deleting and recreating the resource, so nothing is lost: the next start
/// writes a fresh one.
pub const STOPPED_RETENTION_DAYS: i64 = 7;

/// Whether a `Stopped` pod has been unused for longer than the retention. `since` is
/// `status.lastUsedAt`, else the resource's creation time (RFC 3339); a value that does not parse
/// never deletes (a delete must not run on a guess, as the idle stop's rule).
pub fn stopped_past_retention(since: Option<&str>, now: k8s_openapi::jiff::Timestamp) -> bool {
    let Some(since) = since.and_then(|value| value.parse::<k8s_openapi::jiff::Timestamp>().ok())
    else {
        return false;
    };
    now.as_second() - since.as_second() >= STOPPED_RETENTION_DAYS * 24 * 60 * 60
}

/// One status write, skipped when the pod already carries it: a 60-second requeue must not
/// hammer the API server.
async fn patch_status(
    agent_pods: &Api<AgentPod>,
    pod: &AgentPod,
    status: serde_json::Value,
) -> Result<(), kube::Error> {
    if crate::conditions::status_is_current(pod.status.as_ref(), &status) {
        return Ok(());
    }
    agent_pods
        .patch_status(
            &pod.name_any(),
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": status })),
        )
        .await?;
    crate::metrics::record_status_write("agent_pod");
    Ok(())
}

fn is_not_found(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(response) if response.code == 404)
}

fn is_already_exists(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(response) if response.code == 409)
}

/// The door Secret, created once and then kept in step with the `AgentPod` (#2384 hardening). The
/// name is fixed, so a recreated `AgentPod` finds the old Secret still owned by the deleted
/// object: the patch branch moves the owner reference to the new UID and rewrites the value.
/// Skipping an existing Secret would leave the recreated pod with a door that refuses the token
/// Nova holds.
async fn ensure_door_secret(
    client: Client,
    pod: &AgentPod,
    namespace: &str,
    token: &str,
) -> Result<(), kube::Error> {
    let secrets: Api<Secret> = Api::namespaced(client, namespace);
    let rendered = door_secret(pod, namespace, token);
    let name = rendered.name_any();
    let create = async {
        match secrets.create(&PostParams::default(), &rendered).await {
            Ok(_) => Ok(()),
            // Another pass created it between the read and the write.
            Err(error) if is_already_exists(&error) => Ok(()),
            Err(error) => Err(error),
        }
    };
    let existing = match secrets.get(&name).await {
        Ok(secret) => secret,
        Err(error) if is_not_found(&error) => return create.await,
        Err(error) => return Err(error),
    };
    let owner_of = |secret: &Secret| {
        secret
            .metadata
            .owner_references
            .as_ref()
            .and_then(|owners| owners.first())
            .map(|owner| owner.uid.clone())
    };
    let value_of = |secret: &Secret| {
        secret
            .data
            .as_ref()
            .and_then(|data| data.get(DOOR_SECRET_KEY))
            .map(|value| value.0.clone())
    };
    if owner_of(&existing) == owner_of(&rendered)
        && value_of(&existing).as_deref() == Some(token.as_bytes())
    {
        return Ok(());
    }
    let patch = json!({
        "metadata": { "ownerReferences": &rendered.metadata.owner_references },
        "data": &rendered.data,
    });
    match secrets
        .patch(&name, &PatchParams::default(), &Patch::Merge(patch))
        .await
    {
        Ok(_) => Ok(()),
        // The Secret went away between the read and the write: recreate it.
        Err(error) if is_not_found(&error) => create.await,
        Err(error) => Err(error),
    }
}

/// A Pod somebody else created sits under the rendered name. Never adopt it: report why and come
/// back, so the person's agent pod appears once the squatter is gone (#2488).
async fn refuse_foreign_pod(
    agent_pods: &Api<AgentPod>,
    pod: &AgentPod,
    pod_name: &str,
    generation: Option<i64>,
) -> Result<Action, kube::Error> {
    let message =
        format!("a Pod named {pod_name} exists that this operator did not create; delete it");
    patch_status(
        agent_pods,
        pod,
        json!({
            "phase": "Failed",
            "message": message,
            // Nothing of ours is bound any more: Nova refuses a token whose pod-uid is unrecorded.
            "podName": null,
            "podUid": null,
            "observedGeneration": generation,
        }),
    )
    .await?;
    tracing::info!(agent_pod = %pod.name_any(), %message, "agent pod not adopted");
    Ok(Action::requeue(Duration::from_secs(30)))
}

pub async fn reconcile_agent_pod(
    pod: Arc<AgentPod>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    // Nothing to clean up: the Pod, the ServiceAccount and the NetworkPolicy carry the owner
    // reference, so the API server's garbage collector removes them.
    if pod.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    // A stopped `AgentPod` stays stopped: Nova starts the pod again by deleting and recreating
    // the resource (slice 3), so the controller never resurrects one the idle stop deleted. Its
    // own status patch wakes the watch, so this gate is what ends the loop. After the retention
    // it is deleted (#3058); the door Secret follows through its ownerReference. Until then the
    // reconcile looks again every hour, because nothing else changes on a stopped resource.
    if already_stopped(&pod) {
        let since = pod
            .status
            .as_ref()
            .and_then(|status| status.last_used_at.clone())
            .or_else(|| {
                pod.metadata
                    .creation_timestamp
                    .as_ref()
                    .map(|time| time.0.to_string())
            });
        if !stopped_past_retention(since.as_deref(), k8s_openapi::jiff::Timestamp::now()) {
            return Ok(Action::requeue(Duration::from_secs(3600)));
        }
        let namespace = pod.namespace().unwrap_or_else(|| "default".into());
        let agent_pods: Api<AgentPod> = Api::namespaced(ctx.client.clone(), &namespace);
        // The UID precondition: never delete a newer AgentPod that took the same name.
        match agent_pods
            .delete(
                &pod.name_any(),
                &DeleteParams {
                    preconditions: Some(Preconditions {
                        uid: pod.metadata.uid.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => return Err(error),
        }
        tracing::info!(agent_pod = %pod.name_any(), %namespace, "stopped agent pod deleted after its retention");
        return Ok(Action::await_change());
    }
    let name = pod.name_any();
    let namespace = pod.namespace().unwrap_or_else(|| "default".into());
    let generation = pod.metadata.generation;
    let agent_pods: Api<AgentPod> = Api::namespaced(ctx.client.clone(), &namespace);

    if let Err(message) = validate(&pod) {
        patch_status(
            &agent_pods,
            &pod,
            json!({
                "phase": "Failed",
                "message": message,
                "observedGeneration": generation,
            }),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, %message, "agent pod is invalid");
        return Ok(Action::await_change());
    }

    // The credential Nova wrote when it created this `AgentPod` (#2384 hardening). Without it
    // there is nothing to mount, and a pod whose door nobody can open must not start: Nova
    // deletes and recreates a `Failed` pod, which writes a fresh token.
    let door_token = pod
        .metadata
        .annotations
        .as_ref()
        .and_then(|annotations| annotations.get(DOOR_TOKEN_ANNOTATION))
        .map(|token| token.trim())
        .filter(|token| token.len() >= DOOR_TOKEN_MIN_LEN)
        .map(str::to_string);
    let Some(door_token) = door_token else {
        let message = "the agent pod has no door credential; start it again";
        patch_status(
            &agent_pods,
            &pod,
            json!({"phase": "Failed", "message": message}),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, %message, "agent pod has no door credential");
        return Ok(Action::await_change());
    };

    let apply = PatchParams::apply(crate::objects::FIELD_MANAGER).force();
    let account = service_account(&pod, &namespace);
    let rendered = self::pod(&pod, &namespace);
    let policy = network_policy(&pod, &namespace);
    let door = service(&pod, &namespace);
    let pod_name = rendered.name_any();

    // The Secret must exist before the Pod that requires it: `optional: false` holds the
    // container in `CreateContainerConfigError` until it does. The error is reported like the
    // envelope's own: the person sees why and the retry creates it.
    if let Err(error) = ensure_door_secret(ctx.client.clone(), &pod, &namespace, &door_token).await
    {
        patch_status(
            &agent_pods,
            &pod,
            json!({
                "phase": "Failed",
                "message": error.to_string(),
                "observedGeneration": generation,
            }),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, %error, "agent pod door secret not ensured");
        return Ok(Action::requeue(Duration::from_secs(30)));
    }

    // Only a Pod this operator created may carry an agent token, and the API server's UID is what
    // says so: the operator records `status.podUid` when it creates the Pod and never takes over
    // a Pod that exists under the rendered name (#2488). Nova binds the person's identity to that
    // UID, so an adopted Pod of a squatter would become that person's agent. Nothing below applies
    // the Pod: an apply takes over whatever holds the name.
    let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &namespace);
    let recorded_uid = pod
        .status
        .as_ref()
        .and_then(|status| status.pod_uid.clone())
        .filter(|uid| !uid.is_empty());
    let observed = pod
        .status
        .as_ref()
        .and_then(|status| status.observed_generation);
    let existing = match pods.get(&pod_name).await {
        Ok(existing) => Some(existing),
        Err(error) if is_not_found(&error) => None,
        // A read that failed is not an absent Pod: let the retry decide.
        Err(error) => return Err(error),
    };
    let state = pod_state(recorded_uid.as_deref(), existing.as_ref());
    let mut replace = matches!(state, PodState::Absent | PodState::Unrecorded);
    let mut deleting_uid: Option<String> = None;
    match state {
        // The idle stop deleted the Pod and its status write was lost, or somebody deleted the
        // Pod: Nova starts a stopped pod by deleting and recreating the resource, so this pass
        // stops it instead of starting a new Pod the idle clock would stop again (#2529 item 4).
        PodState::Stopped => {
            patch_status(
                &agent_pods,
                &pod,
                json!({
                    "phase": "Stopped",
                    "podName": null,
                    "podUid": null,
                    "lastUsedAt": pod
                        .status
                        .as_ref()
                        .and_then(|status| status.last_used_at.clone()),
                    "message": "stopped: its pod is gone; start it again to run",
                    "observedGeneration": generation,
                }),
            )
            .await?;
            tracing::info!(agent_pod = %name, %namespace, "agent pod stopped: its pod is gone");
            return Ok(Action::await_change());
        }
        PodState::Foreign => {
            return refuse_foreign_pod(&agent_pods, &pod, &pod_name, generation).await;
        }
        // A Pod exists whose UID was never recorded: the create succeeded and the process died
        // before the status write, or somebody else made it. The name is this AgentPod's slot;
        // replace the Pod and record the new UID. It is never adopted (#2488, #2529 item 3).
        PodState::Unrecorded => {
            deleting_uid = existing
                .as_ref()
                .and_then(|existing| existing.metadata.uid.clone());
            let params = DeleteParams {
                preconditions: Some(Preconditions {
                    uid: existing
                        .as_ref()
                        .and_then(|existing| existing.metadata.uid.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            };
            match pods.delete(&pod_name, &params).await {
                Ok(_) => {}
                Err(error) if is_not_found(&error) => {}
                Err(error) => return Err(error),
            }
        }
        PodState::Recorded => {
            let Some(existing) = &existing else {
                unreachable!("PodState::Recorded needs a live Pod");
            };
            // The Pod's spec is immutable apart from the container image, and re-applying it would
            // adopt whatever holds the name. A spec change replaces the Pod instead; the delete names
            // the UID we recorded, so it can never remove a Pod that only took the name.
            let spec_changed = matches!((generation, observed), (Some(generation), Some(observed)) if generation > observed);
            if spec_changed || image_of(existing) != image_of(&rendered) {
                let params = DeleteParams {
                    preconditions: Some(Preconditions {
                        uid: recorded_uid.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                deleting_uid = recorded_uid.clone();
                match pods.delete(&pod_name, &params).await {
                    Ok(_) => {}
                    Err(error) if is_not_found(&error) => {}
                    Err(error) => return Err(error),
                }
                replace = true;
            }
        }
        PodState::Absent => {}
    }
    let mut created_uid = None;
    if replace {
        let created = match pods.create(&PostParams::default(), &rendered).await {
            Ok(created) => created,
            // The name is still taken, by our own Pod on its way out or by somebody else's.
            Err(error) if is_already_exists(&error) => {
                let ours = match pods.get(&pod_name).await {
                    Ok(live) => {
                        recorded_pod(recorded_uid.as_deref(), &live)
                            || (deleting_uid.is_some()
                                && live.metadata.uid.as_deref() == deleting_uid.as_deref())
                    }
                    Err(_) => false,
                };
                if ours {
                    return Ok(Action::requeue(Duration::from_secs(5)));
                }
                return refuse_foreign_pod(&agent_pods, &pod, &pod_name, generation).await;
            }
            Err(error) => return Err(error),
        };
        created_uid = created.metadata.uid.clone().filter(|uid| !uid.is_empty());
        // Record the binding before anything else: a Pod nobody recorded is a Pod nobody may use,
        // so if this write fails the Pod goes away again and the next pass recreates it.
        if let Err(error) = patch_status(
            &agent_pods,
            &pod,
            json!({ "podUid": created_uid, "observedGeneration": generation }),
        )
        .await
        {
            let _ = pods
                .delete(
                    &pod_name,
                    &DeleteParams {
                        preconditions: Some(Preconditions {
                            uid: created_uid.clone(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await;
            return Err(error);
        }
    }
    let applied = async {
        Api::<ServiceAccount>::namespaced(ctx.client.clone(), &namespace)
            .patch(&account.name_any(), &apply, &Patch::Apply(&account))
            .await?;
        Api::<NetworkPolicy>::namespaced(ctx.client.clone(), &namespace)
            .patch(&policy.name_any(), &apply, &Patch::Apply(&policy))
            .await?;
        Api::<Service>::namespaced(ctx.client.clone(), &namespace)
            .patch(&door.name_any(), &apply, &Patch::Apply(&door))
            .await?;
        Ok::<(), kube::Error>(())
    }
    .await;
    if let Err(error) = applied {
        patch_status(
            &agent_pods,
            &pod,
            json!({
                "phase": "Failed",
                "message": error.to_string(),
                "observedGeneration": generation,
            }),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, %error, "agent pod envelope not applied");
        return Ok(Action::requeue(Duration::from_secs(30)));
    }

    let live = match pods.get(&pod_name).await {
        Ok(live) => Some(live),
        Err(error) if is_not_found(&error) => None,
        Err(error) => return Err(error),
    };
    // The Pod that is there now must be the one whose UID this AgentPod recorded; a Pod swapped in
    // after the check above is refused rather than recorded.
    let ours_uid = created_uid.clone().or_else(|| recorded_uid.clone());
    if live
        .as_ref()
        .is_some_and(|live| !recorded_pod(ours_uid.as_deref(), live))
    {
        return refuse_foreign_pod(&agent_pods, &pod, &pod_name, generation).await;
    }
    let phase = phase_of(live.as_ref());
    let pod_uid = live.as_ref().and_then(|live| live.metadata.uid.clone());
    let last_used_at = pod
        .status
        .as_ref()
        .and_then(|status| status.last_used_at.clone());
    let now = k8s_openapi::jiff::Timestamp::now();

    // A `Failed` pod never recovers on its own, so it is stopped here with the kubelet's reason.
    // Nova starts the pod again by deleting and recreating the resource (slice 3b), which is the
    // one way out of `Stopped`.
    if let Some(message) = failed_stop_message(live.as_ref()) {
        match pods.delete(&pod_name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => return Err(error),
        }
        patch_status(
            &agent_pods,
            &pod,
            json!({
                "phase": "Stopped",
                "podName": null,
                "lastUsedAt": last_used_at,
                "message": message,
                "observedGeneration": generation,
            }),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, "agent pod stopped: its pod failed");
        return Ok(Action::await_change());
    }
    if agent_idle_stop(
        last_used_at.as_deref(),
        phase,
        pod.spec.idle_stop_minutes,
        now,
    ) {
        // The delete names the UID of the Pod just verified: it can never remove another Pod.
        match pods
            .delete(
                &pod_name,
                &DeleteParams {
                    preconditions: Some(Preconditions {
                        uid: pod_uid.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => return Err(error),
        }
        patch_status(
            &agent_pods,
            &pod,
            json!({
                "phase": "Stopped",
                "podName": null,
                "podUid": null,
                "lastUsedAt": last_used_at,
                "message": format!(
                    "stopped after {} minutes without a call",
                    pod.spec.idle_stop_minutes
                ),
                "observedGeneration": generation,
            }),
        )
        .await?;
        tracing::info!(agent_pod = %name, %namespace, "agent pod stopped after its idle bound");
        return Ok(Action::await_change());
    }

    let status = json!({
        "phase": phase,
        "podName": pod_name,
        "podUid": pod_uid,
        "lastUsedAt": last_used_at.unwrap_or_else(|| now.to_string()),
        // A merge patch deletes `message` with a null, which clears a `Failed` message once the
        // pod runs again; `status_is_current` treats a null as a no-op on an absent key.
        "message": null,
        "observedGeneration": generation,
    });
    patch_status(&agent_pods, &pod, status).await?;

    match phase {
        // A timer, because the idle clock runs while nothing changes.
        "Pending" | "Running" => Ok(Action::requeue(Duration::from_secs(60))),
        _ => Ok(Action::await_change()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The token Nova writes on the `AgentPod` (48 lower-case hex characters).
    const DOOR_TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef";

    fn agent_pod() -> AgentPod {
        let mut pod: AgentPod = serde_json::from_value(json!({
            "metadata": {"name": "p-alice", "namespace": "stardelt", "uid": "u-1"},
            "spec": {
                "owner": "6f1c1b8e-2f63-4a4f-9d39-5f0a1c2d3e4f",
                "groups": ["demo"],
                "image": "ghcr.io/stardelt/agent:v0.0.6",
                "modelEndpoint": "default"
            }
        }))
        .expect("the test AgentPod deserialises");
        pod.metadata.annotations = Some(BTreeMap::from([(
            DOOR_TOKEN_ANNOTATION.to_string(),
            DOOR_TOKEN.to_string(),
        )]));
        pod
    }

    #[test]
    fn the_envelope_carries_the_name_and_owner() {
        let pod = agent_pod();
        let account = service_account(&pod, "stardelt");
        let rendered = self::pod(&pod, "stardelt");
        let policy = network_policy(&pod, "stardelt");
        let door = service(&pod, "stardelt");
        let rendered_objects = [
            (
                account.metadata.name.clone(),
                account.metadata.labels.clone(),
                account.metadata.owner_references.clone(),
            ),
            (
                rendered.metadata.name.clone(),
                rendered.metadata.labels.clone(),
                rendered.metadata.owner_references.clone(),
            ),
            (
                policy.metadata.name.clone(),
                policy.metadata.labels.clone(),
                policy.metadata.owner_references.clone(),
            ),
            (
                door.metadata.name.clone(),
                door.metadata.labels.clone(),
                door.metadata.owner_references.clone(),
            ),
        ];
        for (name, labels, owners) in rendered_objects {
            assert_eq!(name.as_deref(), Some("agent-p-alice"));
            let labels = labels.expect("labels");
            assert_eq!(
                labels.get(AGENT_POD_LABEL).map(String::as_str),
                Some("p-alice")
            );
            let owner = owners.expect("an owner reference").remove(0);
            assert_eq!(owner.kind, "AgentPod");
            assert_eq!(owner.uid, "u-1");
            assert_eq!(owner.controller, Some(true));
        }
    }

    /// `status.podUid` is an identity binding (#2488): only the Pod whose UID the operator
    /// recorded may carry an agent token, never one that took the rendered name — whatever owner
    /// references it carries.
    #[test]
    fn only_the_pod_with_the_recorded_uid_is_recognised() {
        let agent = agent_pod();
        // The Pod as the API server returned it after the operator created it.
        let mut own = self::pod(&agent, "stardelt");
        own.metadata.uid = Some("u-pod-1".into());
        assert!(recorded_pod(Some("u-pod-1"), &own));

        // A squatter that carries a perfect owner reference to this `AgentPod` still has another
        // UID, so it is refused.
        let mut squatter = own.clone();
        squatter.metadata.uid = Some("u-2".into());
        assert!(!recorded_pod(Some("u-pod-1"), &squatter));

        // Nothing recorded: no Pod is ours (the operator records one when it creates the Pod).
        assert!(!recorded_pod(None, &own));
        assert!(!recorded_pod(Some(""), &own));

        // A Pod the API server gave no UID cannot be bound.
        let mut anonymous = own.clone();
        anonymous.metadata.uid = None;
        assert!(!recorded_pod(Some("u-pod-1"), &anonymous));
    }

    /// The reconcile's whole decision, before it writes anything (#2529): a recorded UID with no
    /// Pod is `Stopped`, an unrecorded Pod is replaced, a foreign UID is refused.
    #[test]
    fn the_pod_state_covers_every_case() {
        let agent = agent_pod();
        let mut own = self::pod(&agent, "stardelt");
        own.metadata.uid = Some("u-pod-1".into());
        assert_eq!(pod_state(None, None), PodState::Absent);
        assert_eq!(pod_state(Some("u-pod-1"), None), PodState::Stopped);
        assert_eq!(pod_state(None, Some(&own)), PodState::Unrecorded);
        assert_eq!(pod_state(Some("u-pod-1"), Some(&own)), PodState::Recorded);
        assert_eq!(pod_state(Some("u-other"), Some(&own)), PodState::Foreign);
    }

    #[test]
    fn the_service_account_has_no_automatic_token() {
        let pod = agent_pod();
        assert_eq!(
            service_account(&pod, "stardelt").automount_service_account_token,
            Some(false)
        );
        assert_eq!(
            self::pod(&pod, "stardelt")
                .spec
                .expect("spec")
                .automount_service_account_token,
            Some(false)
        );
    }

    /// The Nova proxy dials `agent-<name>.<namespace>.svc.cluster.local:<port>`; the selector is
    /// the pod's own labels, so the endpoints are that one pod and nothing else.
    #[test]
    fn the_door_has_one_address() {
        let pod = agent_pod();
        let door = service(&pod, "stardelt");
        assert_eq!(door.metadata.name.as_deref(), Some("agent-p-alice"));
        let spec = door.spec.expect("a spec");
        assert_eq!(spec.type_.as_deref(), None, "ClusterIP is the default");
        assert_eq!(spec.selector.expect("a selector"), labels(&pod));
        let port = spec.ports.expect("a port").remove(0);
        assert_eq!(port.name.as_deref(), Some("agent"));
        assert_eq!(port.port, AGENT_PORT);
        assert_eq!(port.target_port, Some(IntOrString::Int(AGENT_PORT)));
    }

    #[test]
    fn the_pod_carries_a_nova_agent_token() {
        let pod = agent_pod();
        let rendered = self::pod(&pod, "stardelt");
        let spec = rendered.spec.as_ref().expect("spec");
        let volumes = spec.volumes.as_ref().expect("volumes");
        let token = volumes
            .iter()
            .find(|volume| volume.name == "nova-agent-token")
            .expect("the token volume");
        let source = token
            .projected
            .as_ref()
            .and_then(|projected| projected.sources.as_ref())
            .and_then(|sources| sources.first())
            .and_then(|projection| projection.service_account_token.as_ref())
            .expect("a projected service account token");
        assert_eq!(source.audience.as_deref(), Some("nova-agent"));
        assert_eq!(source.expiration_seconds, Some(600));
        assert_eq!(source.path, "token");
        let container = &spec.containers[0];
        let token_mount = container
            .volume_mounts
            .as_ref()
            .expect("mounts")
            .iter()
            .find(|mount| mount.name == "nova-agent-token")
            .expect("the token mount");
        assert_eq!(token_mount.mount_path, AGENT_TOKEN_MOUNT);
        assert_eq!(token_mount.read_only, Some(true));
        assert_eq!(
            container.command.as_ref().expect("a command"),
            &vec![
                "stardelt".to_string(),
                "agent".to_string(),
                "serve".to_string(),
                "--bind".to_string(),
                "0.0.0.0".to_string()
            ]
        );
        assert_eq!(
            container.env.as_ref().expect("env").iter().find_map(|env| {
                (env.name == "STARDELT_TOKEN_FILE").then(|| env.value.clone().unwrap())
            }),
            Some("/var/run/secrets/nova-agent/token".to_string())
        );
        let ports = container.ports.as_ref().expect("ports");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].container_port, AGENT_PORT);
        // The three scratch directories are writable; only the token is read-only.
        for name in ["work", "home", "tmp"] {
            let scratch = container
                .volume_mounts
                .as_ref()
                .expect("mounts")
                .iter()
                .find(|mount| mount.name == name)
                .expect("a scratch mount");
            assert_eq!(scratch.read_only, Some(false), "{name}");
        }
    }

    /// The pod's door requires the credential Nova holds: the value comes from the Secret, never
    /// from the Pod spec (#2384 hardening).
    #[test]
    fn the_pod_carries_a_door_token() {
        let pod = agent_pod();
        let rendered = self::pod(&pod, "stardelt");
        let container = &rendered.spec.as_ref().expect("spec").containers[0];
        let door = container
            .env
            .as_ref()
            .expect("env")
            .iter()
            .find(|env| env.name == "STARDELT_DOOR_TOKEN")
            .expect("the door token env");
        assert_eq!(door.value, None, "the token is never a literal");
        let selector = door
            .value_from
            .as_ref()
            .and_then(|source| source.secret_key_ref.as_ref())
            .expect("a secretKeyRef");
        assert_eq!(selector.name, "p-alice-door");
        assert_eq!(selector.key, DOOR_SECRET_KEY);
        assert_eq!(selector.optional, Some(false));
    }

    #[test]
    fn the_door_secret_holds_the_token_and_belongs_to_the_pod() {
        let pod = agent_pod();
        let secret = door_secret(&pod, "stardelt", DOOR_TOKEN);
        assert_eq!(secret.metadata.name.as_deref(), Some("p-alice-door"));
        assert_eq!(secret.metadata.namespace.as_deref(), Some("stardelt"));
        assert_eq!(secret.metadata.labels, Some(labels(&pod)));
        assert_eq!(secret.type_.as_deref(), Some("Opaque"));
        let owner = secret
            .metadata
            .owner_references
            .expect("an owner")
            .remove(0);
        assert_eq!(owner.kind, "AgentPod");
        assert_eq!(owner.uid, "u-1");
        let data = secret.data.expect("data");
        assert_eq!(
            String::from_utf8(data[DOOR_SECRET_KEY].0.clone()).expect("the token is utf-8"),
            DOOR_TOKEN
        );
    }

    #[test]
    fn the_pod_cannot_escalate() {
        let pod = agent_pod();
        let rendered = self::pod(&pod, "stardelt");
        let container = &rendered.spec.as_ref().expect("spec").containers[0];
        let security = container.security_context.as_ref().expect("security");
        assert_eq!(security.allow_privilege_escalation, Some(false));
        assert_eq!(security.read_only_root_filesystem, Some(true));
        assert_eq!(
            security
                .capabilities
                .as_ref()
                .and_then(|capabilities| capabilities.drop.as_ref()),
            Some(&vec!["ALL".to_string()])
        );
        assert_eq!(
            rendered
                .spec
                .as_ref()
                .unwrap()
                .security_context
                .as_ref()
                .unwrap()
                .run_as_non_root,
            Some(true)
        );
    }

    #[test]
    fn the_policy_allows_only_dns_and_nova() {
        let pod = agent_pod();
        let policy = network_policy(&pod, "stardelt");
        let spec = policy.spec.as_ref().expect("spec");
        assert_eq!(
            spec.policy_types.as_ref().unwrap(),
            &vec!["Ingress".to_string(), "Egress".to_string()]
        );
        let ingress = spec.ingress.as_ref().expect("ingress");
        assert_eq!(ingress.len(), 1, "{ingress:?}");
        let peer = &ingress[0].from.as_ref().expect("from")[0];
        assert_eq!(
            peer.pod_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .and_then(|labels| labels.get(crate::nova::POD_LABEL))
                .map(String::as_str),
            Some("true")
        );
        assert!(
            peer.pod_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .map(|labels| !labels.contains_key("app.kubernetes.io/name"))
                .expect("pod selector match_labels")
        );
        assert_eq!(
            ingress[0]
                .ports
                .as_ref()
                .and_then(|ports| ports.first())
                .and_then(|port| port.port.as_ref()),
            Some(&IntOrString::Int(AGENT_PORT))
        );
        let rules = spec.egress.as_ref().expect("egress");
        assert_eq!(rules.len(), 2, "{rules:?}");
        assert_eq!(
            rules[0].ports.as_ref().unwrap(),
            &vec![port(53), port_udp(53)]
        );
        assert_eq!(
            rules[0].to.as_ref().unwrap()[0]
                .namespace_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .and_then(|labels| labels.get("kubernetes.io/metadata.name"))
                .map(String::as_str),
            Some("kube-system")
        );
        let nova = &rules[1].to.as_ref().unwrap()[0];
        assert_eq!(
            nova.namespace_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .and_then(|labels| labels.get("kubernetes.io/metadata.name"))
                .map(String::as_str),
            Some("stardelt")
        );
        assert_eq!(
            nova.pod_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .and_then(|labels| labels.get(crate::nova::POD_LABEL))
                .map(String::as_str),
            Some("true")
        );
        assert!(
            nova.pod_selector
                .as_ref()
                .and_then(|selector| selector.match_labels.as_ref())
                .map(|labels| !labels.contains_key("app.kubernetes.io/name"))
                .expect("pod selector match_labels")
        );
        assert_eq!(
            rules[1].ports.as_ref().unwrap(),
            &vec![port(NOVA_SERVICE_PORT)]
        );
        assert!(nova.ip_block.is_none());
    }

    fn at(minutes: i64) -> k8s_openapi::jiff::Timestamp {
        k8s_openapi::jiff::Timestamp::from_second(1_700_000_000 - minutes * 60).unwrap()
    }

    #[test]
    fn a_used_pod_is_not_stopped() {
        let last = at(30).to_string();
        assert!(!agent_idle_stop(Some(&last), "Running", 60, at(0)));
    }

    #[test]
    fn an_idle_pod_is_stopped() {
        let last = at(60).to_string();
        assert!(agent_idle_stop(Some(&last), "Running", 60, at(0)));
    }

    #[test]
    fn a_stopped_phase_never_stops() {
        let last = at(600).to_string();
        assert!(!agent_idle_stop(Some(&last), "Stopped", 60, at(0)));
        assert!(!agent_idle_stop(None, "Pending", 60, at(0)));
    }

    #[test]
    fn a_stuck_pending_pod_is_stopped_after_its_bound() {
        let last = at(60).to_string();
        assert!(agent_idle_stop(Some(&last), "Pending", 60, at(0)));
        let fresh = at(30).to_string();
        assert!(!agent_idle_stop(Some(&fresh), "Pending", 60, at(0)));
        assert!(!agent_idle_stop(Some(&last), "Failed", 60, at(0)));
    }

    fn live_pod(phase: &str, reason: Option<&str>, message: Option<&str>) -> Pod {
        serde_json::from_value(json!({
            "metadata": {"name": "agent-p-alice", "namespace": "stardelt"},
            "status": {"phase": phase, "reason": reason, "message": message}
        }))
        .expect("the test Pod deserialises")
    }

    #[test]
    fn a_failed_pod_is_stopped_with_the_kubelets_reason() {
        let failed = live_pod(
            "Failed",
            Some("Evicted"),
            Some("The node was low on resource"),
        );
        let message = failed_stop_message(Some(&failed)).expect("a failed pod stops");
        assert!(
            message.starts_with("stopped: the pod failed (Evicted)"),
            "{message}"
        );
        assert!(message.contains("low on resource"), "{message}");
        assert_eq!(
            failed_stop_message(Some(&live_pod("Failed", None, None))).as_deref(),
            Some("stopped: the pod failed (Failed)")
        );
    }

    #[test]
    fn a_pod_that_did_not_fail_is_not_stopped_as_failed() {
        assert!(failed_stop_message(None).is_none());
        assert!(failed_stop_message(Some(&live_pod("Running", None, None))).is_none());
        assert!(failed_stop_message(Some(&live_pod("Pending", None, None))).is_none());
        let mut pod = live_pod("Pending", None, None);
        pod.status = None;
        assert!(failed_stop_message(Some(&pod)).is_none());
    }

    #[test]
    fn an_unparsable_heartbeat_never_stops() {
        assert!(!agent_idle_stop(Some("yesterday"), "Running", 60, at(0)));
        assert!(!agent_idle_stop(None, "Running", 60, at(0)));
    }

    #[test]
    fn a_stopped_agent_pod_stays_stopped() {
        let mut pod = agent_pod();
        assert!(!already_stopped(&pod), "a fresh AgentPod has no status");
        pod.status = Some(crate::crd::AgentPodStatus {
            phase: "Running".into(),
            ..Default::default()
        });
        assert!(!already_stopped(&pod));
        pod.status = Some(crate::crd::AgentPodStatus {
            phase: "Stopped".into(),
            pod_name: None,
            ..Default::default()
        });
        assert!(already_stopped(&pod));
    }

    #[test]
    fn a_stopped_pod_inside_its_retention_is_kept() {
        assert!(!stopped_past_retention(
            Some(&at(6 * 24 * 60).to_string()),
            at(0)
        ));
    }

    #[test]
    fn a_stopped_pod_past_its_retention_is_deleted_by_the_rule() {
        assert!(stopped_past_retention(
            Some(&at(7 * 24 * 60).to_string()),
            at(0)
        ));
        assert!(!stopped_past_retention(None, at(0)));
        assert!(!stopped_past_retention(Some("yesterday"), at(0)));
    }

    use std::sync::Mutex;

    /// A kube client that answers every request from `handler(method, path, body)` and records
    /// each request with its body (#2600, #2642).
    fn mock_api<F>(handler: F) -> (kube::Client, std::sync::Arc<Mutex<Vec<String>>>)
    where
        F: Fn(&str, &str, &str) -> (u16, String) + Send + Sync + 'static,
    {
        use http_body_util::BodyExt;
        let requests: std::sync::Arc<Mutex<Vec<String>>> = std::sync::Arc::default();
        let recorder = requests.clone();
        let handler = std::sync::Arc::new(handler);
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let handler = handler.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect()
                    .await
                    .map(|collected| collected.to_bytes())
                    .unwrap_or_default();
                let body = String::from_utf8_lossy(&body).to_string();
                recorder
                    .lock()
                    .expect("requests poisoned")
                    .push(format!("{method} {path} {body}"));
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
        (kube::Client::new(service, "stardelt"), requests)
    }

    /// [`mock_api`] for a handler that does not read the request body.
    fn mock_pods(
        handler: fn(&str, &str) -> (u16, String),
    ) -> (kube::Client, std::sync::Arc<Mutex<Vec<String>>>) {
        mock_api(move |method, path, _body| handler(method, path))
    }

    const NOT_FOUND: &str =
        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}"#;

    /// A merge patch, as the API server applies one: null deletes a key.
    fn merge(target: &mut serde_json::Value, patch: &serde_json::Value) {
        if let serde_json::Value::Object(fields) = patch
            && let serde_json::Value::Object(found) = target
        {
            for (key, value) in fields {
                match (found.get_mut(key), value.is_null()) {
                    (Some(existing), false) => merge(existing, value),
                    (Some(_), true) => {
                        found.remove(key);
                    }
                    (None, false) => {
                        found.insert(key.clone(), value.clone());
                    }
                    (None, true) => {}
                }
            }
            return;
        }
        if !patch.is_null() {
            *target = patch.clone();
        }
    }

    /// The API server the door-Secret tests run against: the `AgentPod`, the Pod and the Secret
    /// are kept, so two reconciles see each other's writes.
    #[derive(Default)]
    struct Cluster {
        agent: serde_json::Value,
        pod: Option<serde_json::Value>,
        secret: Option<serde_json::Value>,
        pods_created: usize,
        secret_creates: usize,
        secret_patches: usize,
    }

    fn cluster_api(
        cluster: std::sync::Arc<Mutex<Cluster>>,
    ) -> (kube::Client, std::sync::Arc<Mutex<Vec<String>>>) {
        mock_api(move |method, path, body| {
            let mut cluster = cluster.lock().expect("cluster poisoned");
            let patch: serde_json::Value = serde_json::from_str(body).unwrap_or_default();
            match (method, path) {
                ("PATCH", path) if path.ends_with("/agentpods/p-alice/status") => {
                    merge(&mut cluster.agent["status"], &patch["status"]);
                    (200, cluster.agent.to_string())
                }
                ("GET", "/api/v1/namespaces/stardelt/pods/agent-p-alice") => match &cluster.pod {
                    Some(pod) => (200, pod.to_string()),
                    None => (404, NOT_FOUND.into()),
                },
                ("POST", "/api/v1/namespaces/stardelt/pods") => {
                    let mut created = patch.clone();
                    created["metadata"]["uid"] = json!("u-pod-new");
                    created["status"] = json!({
                        "phase": "Running",
                        "conditions": [{"type": "Ready", "status": "True"}],
                    });
                    cluster.pod = Some(created.clone());
                    cluster.pods_created += 1;
                    (201, created.to_string())
                }
                ("DELETE", path) if path.ends_with("/pods/agent-p-alice") => {
                    cluster.pod = None;
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
                    )
                }
                ("GET", "/api/v1/namespaces/stardelt/secrets/p-alice-door") => {
                    match &cluster.secret {
                        Some(secret) => (200, secret.to_string()),
                        None => (404, NOT_FOUND.into()),
                    }
                }
                ("POST", "/api/v1/namespaces/stardelt/secrets") => {
                    cluster.secret = Some(patch.clone());
                    cluster.secret_creates += 1;
                    (201, patch.to_string())
                }
                ("PATCH", "/api/v1/namespaces/stardelt/secrets/p-alice-door") => {
                    let answer = {
                        let Some(secret) = cluster.secret.as_mut() else {
                            return (404, NOT_FOUND.into());
                        };
                        merge(secret, &patch);
                        secret.to_string()
                    };
                    cluster.secret_patches += 1;
                    (200, answer)
                }
                // The envelope's server-side applies: the object as sent is the answer.
                ("PATCH", path)
                    if path.starts_with("/api/v1/namespaces/stardelt/serviceaccounts/")
                        || path.starts_with(
                            "/apis/networking.k8s.io/v1/namespaces/stardelt/networkpolicies/",
                        )
                        || path.starts_with("/api/v1/namespaces/stardelt/services/") =>
                {
                    (200, body.to_string())
                }
                _ => (404, NOT_FOUND.into()),
            }
        })
    }

    /// The controller's context for a mock API server.
    fn context_for(client: kube::Client) -> std::sync::Arc<crate::controller::Context> {
        std::sync::Arc::new(crate::controller::Context::new(
            client,
            std::sync::Arc::new(crate::helm::testing::RecordingRunner::default()),
        ))
    }

    /// The base64 the API server stores for a Secret value, without a base64 crate.
    fn stored(token: &str) -> serde_json::Value {
        serde_json::to_value(ByteString(token.as_bytes().to_vec())).expect("a ByteString")
    }

    /// #2600: the Pod deleted from `PodState::Unrecorded` keeps the name while it terminates. The
    /// 409 on the create is our own Pod leaving, not a squatter: requeue, never `Failed`.
    #[tokio::test]
    async fn a_pod_on_its_way_out_is_not_foreign() {
        let (client, requests) = mock_pods(|method, path| {
            if method == "GET" && path == "/api/v1/namespaces/stardelt/pods/agent-p-alice" {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Pod","metadata":{"name":"agent-p-alice","namespace":"stardelt","uid":"uid-old","deletionTimestamp":"2026-12-01T15:00:00Z"},"status":{"phase":"Running"}}"#.into(),
                );
            }
            if method == "DELETE" && path.ends_with("/pods/agent-p-alice") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.into(),
                );
            }
            if method == "POST" && path == "/api/v1/namespaces/stardelt/pods" {
                return (
                    409,
                    r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"AlreadyExists","code":409}"#.into(),
                );
            }
            if method == "POST" && path == "/api/v1/namespaces/stardelt/secrets" {
                return (
                    201,
                    r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"p-alice-door","namespace":"stardelt"}}"#.into(),
                );
            }
            (
                404,
                r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404}"#.into(),
            )
        });
        let ctx = std::sync::Arc::new(crate::controller::Context::new(
            client,
            std::sync::Arc::new(crate::helm::testing::RecordingRunner::default()),
        ));
        let mut agent = agent_pod();
        agent.status = None; // no `podUid`: the crash #2545 recovers from

        let action = reconcile_agent_pod(std::sync::Arc::new(agent), ctx)
            .await
            .expect("the reconcile succeeds");

        assert_eq!(action, Action::requeue(Duration::from_secs(5)));
        let seen = requests.lock().expect("requests poisoned").join("\n");
        assert!(
            seen.contains(r#""kind":"Pod""#),
            "the recorder must capture request bodies:\n{seen}"
        );
        assert!(
            !seen.contains("Failed"),
            "the AgentPod must not be reported Failed:\n{seen}"
        );
    }

    /// #2384 hardening: without the credential Nova writes, the pod whose door nobody can open is
    /// never created; the person starts it again and Nova writes a fresh token.
    #[tokio::test]
    async fn a_pod_without_a_door_credential_is_failed() {
        let (client, requests) = mock_pods(|method, path| {
            if method == "PATCH" && path.ends_with("/agentpods/p-alice/status") {
                return (
                    200,
                    json!({
                        "apiVersion": "stardelt.io/v1alpha1",
                        "kind": "AgentPod",
                        "metadata": {"name": "p-alice", "namespace": "stardelt"},
                        "spec": {
                            "owner": "6f1c1b8e-2f63-4a4f-9d39-5f0a1c2d3e4f",
                            "groups": ["demo"],
                            "image": "ghcr.io/stardelt/agent:v0.0.6",
                            "modelEndpoint": "default"
                        },
                        "status": {"phase": "Failed"},
                    })
                    .to_string(),
                );
            }
            (404, NOT_FOUND.into())
        });
        let mut agent = agent_pod();
        agent.metadata.annotations = None;

        let action = reconcile_agent_pod(std::sync::Arc::new(agent), context_for(client))
            .await
            .expect("the reconcile succeeds");

        assert_eq!(action, Action::await_change());
        let seen = requests.lock().expect("requests poisoned").join("\n");
        assert!(
            seen.contains("no door credential"),
            "the person is told why:\n{seen}"
        );
        assert!(
            !seen.contains(r#""kind":"Pod""#) && !seen.contains("/secrets"),
            "neither a Pod nor a Secret is written:\n{seen}"
        );
    }

    #[tokio::test]
    async fn a_reconcile_deletes_a_stopped_pod_past_its_retention() {
        let (client, requests) = mock_pods(|method, path| {
            if method == "DELETE" && path.ends_with("/agentpods/p-alice") {
                return (
                    200,
                    r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.to_string(),
                );
            }
            (404, NOT_FOUND.into())
        });
        let mut agent = agent_pod();
        agent.status = Some(crate::crd::AgentPodStatus {
            phase: "Stopped".into(),
            last_used_at: Some("2026-01-01T00:00:00Z".into()),
            ..Default::default()
        });

        let action = reconcile_agent_pod(std::sync::Arc::new(agent), context_for(client))
            .await
            .expect("the reconcile succeeds");

        assert_eq!(action, Action::await_change());
        let seen = requests.lock().expect("requests poisoned").join("\n");
        assert!(
            seen.lines().any(|line| {
                line.starts_with(
                    "DELETE /apis/stardelt.io/v1alpha1/namespaces/stardelt/agentpods/p-alice",
                ) && line.contains(r#""uid":"u-1""#)
            }),
            "the recorded requests must contain the preconditioned delete:\n{seen}"
        );
    }

    #[tokio::test]
    async fn a_reconcile_keeps_a_stopped_pod_inside_its_retention_and_looks_again() {
        let (client, requests) = mock_pods(|_method, _path| (404, NOT_FOUND.into()));
        let mut agent = agent_pod();
        agent.status = Some(crate::crd::AgentPodStatus {
            phase: "Stopped".into(),
            last_used_at: Some(k8s_openapi::jiff::Timestamp::now().to_string()),
            ..Default::default()
        });

        let action = reconcile_agent_pod(std::sync::Arc::new(agent), context_for(client))
            .await
            .expect("the reconcile succeeds");

        assert_eq!(action, Action::requeue(Duration::from_secs(3600)));
        let seen = requests.lock().expect("requests poisoned").join("\n");
        assert!(
            seen.trim().is_empty(),
            "no request may be made at all:\n{seen}"
        );
    }

    /// #2384 hardening: the door Secret is created once; the next pass finds it in step with the
    /// `AgentPod` and writes nothing.
    #[tokio::test]
    async fn a_door_secret_is_created_once_and_reused() {
        let cluster = std::sync::Arc::new(Mutex::new(Cluster {
            agent: serde_json::to_value(agent_pod()).expect("the AgentPod serialises"),
            ..Cluster::default()
        }));
        let (client, requests) = cluster_api(cluster.clone());
        let ctx = context_for(client);

        let first = reconcile_agent_pod(std::sync::Arc::new(agent_pod()), ctx.clone())
            .await
            .expect("the first reconcile succeeds");
        assert_eq!(first, Action::requeue(Duration::from_secs(60)));

        let second_agent: AgentPod =
            serde_json::from_value(cluster.lock().expect("cluster poisoned").agent.clone())
                .expect("the stored AgentPod deserialises");
        let second = reconcile_agent_pod(std::sync::Arc::new(second_agent), ctx)
            .await
            .expect("the second reconcile succeeds");
        assert_eq!(second, Action::requeue(Duration::from_secs(60)));

        let cluster = cluster.lock().expect("cluster poisoned");
        assert_eq!(cluster.pods_created, 1, "one Pod");
        assert_eq!(cluster.secret_creates, 1, "one Secret create");
        assert_eq!(cluster.secret_patches, 0, "the second pass leaves it alone");
        assert_eq!(
            cluster.secret.as_ref().expect("the Secret")["data"][DOOR_SECRET_KEY],
            stored(DOOR_TOKEN)
        );
        drop(cluster);
        let seen = requests.lock().expect("requests poisoned").join("\n");
        assert_eq!(
            seen.matches("/secrets/p-alice-door").count(),
            2,
            "a read on each pass and no patch:\n{seen}"
        );
    }

    /// #2384 hardening: a recreated `AgentPod` carries a new token, and the Secret still owned by
    /// the deleted object is moved to the new UID and the new value — never skipped.
    #[tokio::test]
    async fn a_recreated_pod_moves_the_door_secret_to_itself() {
        const OLD: &str = "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee";
        const NEW: &str = "ffffffffffffffffffffffffffffffffffffffffffffffff";
        let mut agent = agent_pod();
        agent.metadata.uid = Some("u-2".into());
        agent.metadata.annotations = Some(BTreeMap::from([(
            DOOR_TOKEN_ANNOTATION.to_string(),
            NEW.to_string(),
        )]));
        let cluster = std::sync::Arc::new(Mutex::new(Cluster {
            agent: serde_json::to_value(&agent).expect("the AgentPod serialises"),
            pod: None,
            secret: Some(json!({
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": {
                    "name": "p-alice-door",
                    "namespace": "stardelt",
                    "ownerReferences": [{
                        "apiVersion": "stardelt.io/v1alpha1",
                        "kind": "AgentPod",
                        "name": "p-alice",
                        "uid": "u-1",
                        "controller": true,
                        "blockOwnerDeletion": true
                    }],
                },
                "data": {DOOR_SECRET_KEY: stored(OLD)},
                "type": "Opaque",
            })),
            ..Cluster::default()
        }));
        let (client, _requests) = cluster_api(cluster.clone());

        let action = reconcile_agent_pod(std::sync::Arc::new(agent), context_for(client))
            .await
            .expect("the reconcile succeeds");

        assert_eq!(action, Action::requeue(Duration::from_secs(60)));
        let cluster = cluster.lock().expect("cluster poisoned");
        assert_eq!(cluster.secret_patches, 1, "one patch");
        let secret = cluster.secret.as_ref().expect("the Secret");
        assert_eq!(
            secret["metadata"]["ownerReferences"][0]["uid"],
            json!("u-2"),
            "the Secret moves to the recreated AgentPod"
        );
        assert_eq!(secret["data"][DOOR_SECRET_KEY], stored(NEW));
        assert_eq!(cluster.pods_created, 1, "the new Pod is created");
    }
}
