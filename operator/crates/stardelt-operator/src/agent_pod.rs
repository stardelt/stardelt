//! The `AgentPod` envelope (#2384 slice 2): one `AgentPod` renders into a ServiceAccount with no
//! RBAC, a Pod that carries a projected Kubernetes token whose audience is Nova's, and an
//! egress-only NetworkPolicy that lets the pod reach Nova and nothing else. The controller also
//! owns the idle stop: a pod nobody used for `spec.idleStopMinutes` is deleted, and a stopped
//! `AgentPod` stays stopped until Nova deletes and recreates it (slice 3).
//!
//! The pod never holds a person's token: its identity is the projected `nova-agent` token, which
//! Nova verifies and maps back to `spec.owner`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, EnvVar, Pod, PodSecurityContext, PodSpec,
    ProjectedVolumeSource, SeccompProfile, SecurityContext, ServiceAccount,
    ServiceAccountTokenProjection, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::api::networking::v1::{
    IPBlock, NetworkPolicy, NetworkPolicyEgressRule, NetworkPolicyPeer, NetworkPolicyPort,
    NetworkPolicySpec,
};
use k8s_openapi::apimachinery::pkg::api::resource::Quantity;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{LabelSelector, OwnerReference};
use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;
use kube::api::ObjectMeta;
use kube::api::{DeleteParams, Patch, PatchParams};
use kube::runtime::controller::Action;
use kube::{Api, ResourceExt};
use serde_json::json;

use crate::controller::Context;
use crate::crd::AgentPod;

/// The audience of the token the pod carries to Nova: Nova's TokenReview accepts this audience
/// and nothing else for a pod it can see labelled as an agent pod.
pub const AGENT_TOKEN_AUDIENCE: &str = "nova-agent";
/// Where the kubelet projects the token inside the container.
pub const AGENT_TOKEN_MOUNT: &str = "/var/run/secrets/nova-agent";
/// The label that ties the Pod, the ServiceAccount and the NetworkPolicy to their `AgentPod`.
pub const AGENT_POD_LABEL: &str = "stardelt.io/agent-pod";
/// The annotation that names the person the pod acts as. An annotation, not a label: a label
/// value stops at 63 characters and `spec.owner` allows 128.
pub const AGENT_OF_ANNOTATION: &str = "stardelt.io/agent-of";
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

/// The Pod was created by this `AgentPod`: its owner reference names the object (and its UID,
/// when the object has one). The operator never adopts a pod it did not create — the recorded
/// `status.podUid` is an identity binding for Nova (#2488): a squatter's pod that took the name
/// would otherwise become that person's agent.
fn created_by(pod: &Pod, agent: &AgentPod) -> bool {
    let uid = agent.metadata.uid.clone().unwrap_or_default();
    pod.metadata
        .owner_references
        .as_ref()
        .is_some_and(|owners| {
            owners.iter().any(|owner| {
                owner.kind == "AgentPod"
                    && owner.controller == Some(true)
                    && owner.name == agent.name_any()
                    && (uid.is_empty() || owner.uid == uid)
            })
        })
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
/// projected into it and three writable scratch volumes. What it runs is a placeholder until the
/// panel's worker mode lands (slice 4); `the_pod_carries_a_nova_agent_token` pins the command so
/// the change is deliberate.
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
                command: Some(vec!["/bin/sleep".to_string(), "infinity".to_string()]),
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
                env: Some(vec![
                    env(
                        "STARDELT_NOVA_URL",
                        &format!("http://nova.{namespace}.svc.cluster.local:{NOVA_SERVICE_PORT}"),
                    ),
                    env("STARDELT_AGENT_ENDPOINT", &pod.spec.model_endpoint),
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

/// Egress from the agent pod: DNS and Nova, nothing else. The pod reaches data through Nova, so
/// there is no query engine, no object store and no internet rule.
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
            policy_types: Some(vec!["Egress".to_string()]),
            ingress: None,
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
                // Nova, in this namespace: the pod's only peer.
                NetworkPolicyEgressRule {
                    to: Some(vec![NetworkPolicyPeer {
                        namespace_selector: Some(LabelSelector {
                            match_labels: Some(BTreeMap::from([(
                                "kubernetes.io/metadata.name".to_string(),
                                namespace.to_string(),
                            )])),
                            match_expressions: None,
                        }),
                        ..peer(&[("app.kubernetes.io/name", "nova")])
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
    if phase != "Running" {
        return false;
    }
    let Some(last) =
        last_used_at.and_then(|value| value.parse::<k8s_openapi::jiff::Timestamp>().ok())
    else {
        return false;
    };
    now.as_second() - last.as_second() >= i64::from(idle_minutes) * 60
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
    // own status patch wakes the watch, so this gate is what ends the loop.
    if already_stopped(&pod) {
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

    let apply = PatchParams::apply(crate::objects::FIELD_MANAGER).force();
    let account = service_account(&pod, &namespace);
    let rendered = self::pod(&pod, &namespace);
    let policy = network_policy(&pod, &namespace);
    let pod_name = rendered.name_any();

    // A forced server-side apply takes over the fields of an existing object, so a pod somebody
    // else created under this name would be adopted — and `status.podUid` would name it. Refuse
    // and say why; the person's agent pod comes back once the squatter is gone.
    let pods: Api<Pod> = Api::namespaced(ctx.client.clone(), &namespace);
    if let Ok(existing) = pods.get(&pod_name).await
        && !created_by(&existing, &pod)
    {
        let message =
            format!("a Pod named {pod_name} exists that this operator did not create; delete it");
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
        tracing::info!(agent_pod = %name, %namespace, %message, "agent pod not adopted");
        return Ok(Action::requeue(Duration::from_secs(30)));
    }
    let applied = async {
        Api::<ServiceAccount>::namespaced(ctx.client.clone(), &namespace)
            .patch(&account.name_any(), &apply, &Patch::Apply(&account))
            .await?;
        Api::<Pod>::namespaced(ctx.client.clone(), &namespace)
            .patch(&pod_name, &apply, &Patch::Apply(&rendered))
            .await?;
        Api::<NetworkPolicy>::namespaced(ctx.client.clone(), &namespace)
            .patch(&policy.name_any(), &apply, &Patch::Apply(&policy))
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
    let phase = phase_of(live.as_ref());
    // The Pod's own UID: Nova binds the projected token to it, so a pod that took the
    // recorded name is refused (`status.podUid`).
    let pod_uid = live.as_ref().and_then(|live| live.metadata.uid.clone());
    let last_used_at = pod
        .status
        .as_ref()
        .and_then(|status| status.last_used_at.clone());
    let now = k8s_openapi::jiff::Timestamp::now();

    if agent_idle_stop(
        last_used_at.as_deref(),
        phase,
        pod.spec.idle_stop_minutes,
        now,
    ) {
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

    fn agent_pod() -> AgentPod {
        serde_json::from_value(json!({
            "metadata": {"name": "p-alice", "namespace": "stardelt", "uid": "u-1"},
            "spec": {
                "owner": "6f1c1b8e-2f63-4a4f-9d39-5f0a1c2d3e4f",
                "groups": ["demo"],
                "image": "ghcr.io/stardelt/agent:v0.0.6",
                "modelEndpoint": "default"
            }
        }))
        .expect("the test AgentPod deserialises")
    }

    #[test]
    fn the_envelope_carries_the_name_and_owner() {
        let pod = agent_pod();
        let account = service_account(&pod, "stardelt");
        let rendered = self::pod(&pod, "stardelt");
        let policy = network_policy(&pod, "stardelt");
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

    /// `status.podUid` is an identity binding (#2488): the operator may only record a pod it
    /// created, never one that took the rendered name.
    #[test]
    fn only_the_agent_pods_own_pod_is_recognised() {
        let agent = agent_pod();
        let own = self::pod(&agent, "stardelt");
        assert!(created_by(&own, &agent));

        // A squatter: the name and the spec, no owner reference to this AgentPod.
        let mut squatter = own.clone();
        squatter.metadata.owner_references = None;
        assert!(!created_by(&squatter, &agent));

        // A pod of another AgentPod in the same namespace.
        let mut other = own.clone();
        if let Some(owners) = other.metadata.owner_references.as_mut() {
            owners[0].uid = "u-2".into();
        }
        assert!(!created_by(&other, &agent));

        // Without a UID on the object, the name and kind still decide.
        let mut unnamed = agent.clone();
        unnamed.metadata.uid = None;
        assert!(created_by(&other, &unnamed));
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
            &vec!["/bin/sleep".to_string(), "infinity".to_string()]
        );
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
            &vec!["Egress".to_string()]
        );
        assert!(spec.ingress.is_none());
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
                .and_then(|labels| labels.get("app.kubernetes.io/name"))
                .map(String::as_str),
            Some("nova")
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
}
