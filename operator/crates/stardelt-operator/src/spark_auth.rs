//! The token-checking front of Spark Connect (`stardelt/stardelt#231`, D44 twin of
//! `platform/manifests/spark-connect-auth.yaml`): an Envoy whose `jwt_authn` verifies a
//! Keycloak-signed access token with audience `spark-connect` before a gRPC frame reaches the
//! driver (stardelt#84 Q4, spike stardelt#208), and whose `rbac` filter next to it admits only
//! the groups its caller lists — for the shared front the realm groups `stardelt-users` and
//! `stardelt-admins`, so a valid token of a `visitors`-only person is refused with
//! PERMISSION_DENIED (stardelt#404). Since stardelt/stardelt#1826 slice 1 the same builders
//! render one front per group `SparkCluster` (`spc-<cluster>-auth`), with the cluster's own
//! upstream and its owner group, viewers and admin group.
//!
//! Pure builders, object for object with the platform manifest. The Ingress lives in
//! [`crate::ingress::spark`]; this module builds the ConfigMap, the Deployment, the Service and
//! the NetworkPolicy in front of `spark-connect:15002` or `spc-<cluster>-server:15002`.

use std::collections::BTreeMap;

use k8s_openapi::api::{
    apps::v1::{Deployment, DeploymentSpec},
    core::v1::{
        Capabilities, ConfigMap, ConfigMapVolumeSource, Container, ContainerPort,
        EmptyDirVolumeSource, PodSecurityContext, PodSpec, PodTemplateSpec, Probe,
        ResourceRequirements, SeccompProfile, SecurityContext, Service, ServicePort, ServiceSpec,
        TCPSocketAction, Volume, VolumeMount,
    },
    networking::v1::{
        IPBlock, NetworkPolicy, NetworkPolicyIngressRule, NetworkPolicyPeer, NetworkPolicyPort,
        NetworkPolicySpec,
    },
};
use k8s_openapi::apimachinery::pkg::{
    api::resource::Quantity, apis::meta::v1::LabelSelector, util::intstr::IntOrString,
};
use kube::api::ObjectMeta;

/// The name of every object this front builds; the Ingress is named `spark-connect`.
pub const NAME: &str = "spark-connect-auth";

/// The port the front listens on, and the driver's gRPC port behind it.
pub const PORT: i32 = 15002;

/// The Envoy document itself (`stardelt-platform`'s `data["envoy.yaml"]`, with `__NAMESPACE__`
/// where the two service addresses carried `stardelt`).
pub const ENVOY_CONFIG: &str = include_str!("spark_connect_auth_envoy.yaml");

/// The front's Envoy digest, from `values/spark-connect-auth.yaml` — its own file so the pin
/// check compares one digest with one digest (see the file's comment).
#[derive(serde::Deserialize)]
struct Golden {
    #[serde(rename = "envoyImage")]
    envoy_image: String,
}

fn golden() -> Golden {
    serde_yaml::from_str(include_str!("../values/spark-connect-auth.yaml"))
        .expect("values/spark-connect-auth.yaml is not valid YAML")
}

pub fn envoy_image() -> String {
    golden().envoy_image
}

/// The shared front's document: the `spark-connect` Service in the instance's namespace and the
/// realm groups `stardelt-users` and the instance's admin group.
pub fn envoy_config(
    namespace: &str,
    issuer: &str,
    jwks_uri: &str,
    audience: &str,
    group_claim: &str,
    admin_group: &str,
) -> String {
    envoy_config_for(
        namespace,
        &format!("spark-connect.{namespace}.svc.cluster.local"),
        issuer,
        jwks_uri,
        audience,
        group_claim,
        &["stardelt-users".to_string(), admin_group.to_string()],
    )
}

/// The rendered document: the upstream address, the identity values the instance's mode produced
/// (issuer, JWKS URL and host, audience, group claim) and the groups the RBAC filter admits. One
/// front per group `SparkCluster` renders the same document with its own upstream and groups
/// (stardelt/stardelt#1826 slice 1).
#[allow(clippy::too_many_arguments)]
pub fn envoy_config_for(
    namespace: &str,
    upstream: &str,
    issuer: &str,
    jwks_uri: &str,
    audience: &str,
    group_claim: &str,
    groups: &[String],
) -> String {
    // A public JWKS is served over TLS at the provider; the platform's own is the in-cluster
    // Keycloak Service the front already has a cluster for.
    let jwks_cluster = if jwks_uri.starts_with("https://") {
        "jwks"
    } else {
        "keycloak"
    };
    ENVOY_CONFIG
        .replace("__NAMESPACE__", namespace)
        .replace("__ISSUER_URL__", issuer)
        .replace("__AUDIENCE__", audience)
        .replace("__JWKS_URI__", jwks_uri)
        .replace("__JWKS_CLUSTER__", jwks_cluster)
        .replace("__JWKS_TLS_HOST__", host(issuer))
        .replace("__GROUP_CLAIM__", group_claim)
        .replace("__UPSTREAM__", upstream)
        .replace(
            "__GROUP_PRINCIPALS__",
            &group_principals(group_claim, groups),
        )
}

/// The `principals` list of the RBAC policy: one entry per group, as the platform manifest
/// spells it, joined without a trailing newline.
fn group_principals(group_claim: &str, groups: &[String]) -> String {
    groups
        .iter()
        .map(|group| {
            format!(
                "                              - metadata:
                                  filter: envoy.filters.http.jwt_authn
                                  path: [{{ key: jwt_payload }}, {{ key: {group_claim} }}]
                                  value:
                                    list_match:
                                      one_of:
                                        string_match: {{ exact: \"{group}\" }}"
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// The host of a URL, without its scheme and path (`https://login.example.com/x` →
/// `login.example.com`). The `jwks` cluster's TLS SNI and address.
fn host(url: &str) -> &str {
    url.split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or_default()
}

fn named_name_labels(name: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("app.kubernetes.io/name".to_string(), name.to_string())])
}

fn named_labels(name: &str) -> BTreeMap<String, String> {
    let mut labels = named_name_labels(name);
    labels.insert(
        "app.kubernetes.io/part-of".to_string(),
        "stardelt".to_string(),
    );
    labels
}

fn named_meta(name: &str, namespace: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.to_string()),
        namespace: Some(namespace.to_string()),
        labels: Some(named_labels(name)),
        ..ObjectMeta::default()
    }
}

/// The shared front's ConfigMap in front of `spark-connect:15002`.
#[allow(clippy::too_many_arguments)]
pub fn config_map(
    namespace: &str,
    issuer: &str,
    jwks_uri: &str,
    audience: &str,
    group_claim: &str,
    admin_group: &str,
) -> ConfigMap {
    config_map_named(
        NAME,
        namespace,
        &format!("spark-connect.{namespace}.svc.cluster.local"),
        issuer,
        jwks_uri,
        audience,
        group_claim,
        &["stardelt-users".to_string(), admin_group.to_string()],
    )
}

/// One front's ConfigMap: the Envoy document names `upstream` and admits `groups`.
#[allow(clippy::too_many_arguments)]
pub fn config_map_named(
    name: &str,
    namespace: &str,
    upstream: &str,
    issuer: &str,
    jwks_uri: &str,
    audience: &str,
    group_claim: &str,
    groups: &[String],
) -> ConfigMap {
    ConfigMap {
        metadata: named_meta(name, namespace),
        data: Some(BTreeMap::from([(
            "envoy.yaml".to_string(),
            envoy_config_for(
                namespace,
                upstream,
                issuer,
                jwks_uri,
                audience,
                group_claim,
                groups,
            ),
        )])),
        ..ConfigMap::default()
    }
}

fn probe(initial_delay_seconds: i32, period_seconds: i32) -> Probe {
    Probe {
        tcp_socket: Some(TCPSocketAction {
            port: IntOrString::String("connect".into()),
            ..TCPSocketAction::default()
        }),
        initial_delay_seconds: Some(initial_delay_seconds),
        period_seconds: Some(period_seconds),
        ..Probe::default()
    }
}

/// The front itself: one Envoy container, non-root (the image's own user is 101), a read-only
/// root filesystem and the ConfigMap mounted at `/etc/envoy`.
pub fn deployment(namespace: &str) -> Deployment {
    deployment_named(NAME, namespace, NAME)
}

/// One front's Deployment; its pods read the ConfigMap `config_map` (its own name, or the
/// shared front's `spark-connect-auth`).
pub fn deployment_named(name: &str, namespace: &str, config_map: &str) -> Deployment {
    let selector = LabelSelector {
        match_labels: Some(named_name_labels(name)),
        ..LabelSelector::default()
    };
    Deployment {
        metadata: named_meta(name, namespace),
        spec: DeploymentSpec {
            replicas: Some(1),
            selector,
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(named_labels(name)),
                    ..ObjectMeta::default()
                }),
                spec: Some(PodSpec {
                    security_context: Some(PodSecurityContext {
                        run_as_non_root: Some(true),
                        run_as_user: Some(101),
                        fs_group: Some(101),
                        seccomp_profile: Some(SeccompProfile {
                            type_: "RuntimeDefault".into(),
                            ..SeccompProfile::default()
                        }),
                        ..PodSecurityContext::default()
                    }),
                    containers: vec![Container {
                        name: "envoy".into(),
                        image: Some(envoy_image()),
                        args: Some(vec![
                            "-c".into(),
                            "/etc/envoy/envoy.yaml".into(),
                            "--log-level".into(),
                            "info".into(),
                        ]),
                        ports: Some(vec![ContainerPort {
                            name: Some("connect".into()),
                            container_port: PORT,
                            protocol: Some("TCP".into()),
                            ..ContainerPort::default()
                        }]),
                        readiness_probe: Some(probe(3, 10)),
                        liveness_probe: Some(probe(15, 20)),
                        resources: Some(ResourceRequirements {
                            requests: Some(BTreeMap::from([
                                ("cpu".to_string(), Quantity("50m".into())),
                                ("memory".to_string(), Quantity("64Mi".into())),
                            ])),
                            limits: Some(BTreeMap::from([
                                ("cpu".to_string(), Quantity("500m".into())),
                                ("memory".to_string(), Quantity("256Mi".into())),
                            ])),
                            ..Default::default()
                        }),
                        security_context: Some(SecurityContext {
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                ..Capabilities::default()
                            }),
                            read_only_root_filesystem: Some(true),
                            ..SecurityContext::default()
                        }),
                        volume_mounts: Some(vec![
                            VolumeMount {
                                name: "config".into(),
                                mount_path: "/etc/envoy".into(),
                                read_only: Some(true),
                                ..VolumeMount::default()
                            },
                            VolumeMount {
                                name: "tmp".into(),
                                mount_path: "/tmp".into(),
                                ..VolumeMount::default()
                            },
                        ]),
                        ..Container::default()
                    }],
                    volumes: Some(vec![
                        Volume {
                            name: "config".into(),
                            config_map: Some(ConfigMapVolumeSource {
                                name: config_map.into(),
                                ..ConfigMapVolumeSource::default()
                            }),
                            ..Volume::default()
                        },
                        Volume {
                            name: "tmp".into(),
                            empty_dir: Some(EmptyDirVolumeSource::default()),
                            ..Volume::default()
                        },
                    ]),
                    ..PodSpec::default()
                }),
            },
            ..DeploymentSpec::default()
        },
        ..Deployment::default()
    }
}

pub fn service(namespace: &str) -> Service {
    service_named(NAME, namespace)
}

pub fn service_named(name: &str, namespace: &str) -> Service {
    Service {
        metadata: named_meta(name, namespace),
        spec: Some(ServiceSpec {
            type_: Some("ClusterIP".into()),
            selector: Some(named_name_labels(name)),
            ports: Some(vec![ServicePort {
                name: Some("connect".into()),
                port: PORT,
                target_port: Some(IntOrString::String("connect".into())),
                protocol: Some("TCP".into()),
                ..ServicePort::default()
            }]),
            ..ServiceSpec::default()
        }),
        ..Service::default()
    }
}

/// Who may reach the front: the ingress controller's namespace (`spec.ingress.controllerNamespace`/
/// `className`) and member notebook pods (the in-cluster path a later slice points the library at).
pub fn network_policy(namespace: &str, controller_namespace: &str) -> NetworkPolicy {
    network_policy_named(NAME, namespace, controller_namespace)
}

pub fn network_policy_named(
    name: &str,
    namespace: &str,
    controller_namespace: &str,
) -> NetworkPolicy {
    let peer = |labels: &[(&str, &str)]| NetworkPolicyPeer {
        pod_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from_iter(
                labels
                    .iter()
                    .map(|(key, value)| ((*key).to_string(), (*value).to_string())),
            )),
            ..LabelSelector::default()
        }),
        namespace_selector: None,
        ip_block: None::<IPBlock>,
    };
    let controller = |namespace: &str| NetworkPolicyPeer {
        namespace_selector: Some(LabelSelector {
            match_labels: Some(BTreeMap::from([(
                "kubernetes.io/metadata.name".to_string(),
                namespace.to_string(),
            )])),
            ..LabelSelector::default()
        }),
        ..NetworkPolicyPeer::default()
    };
    NetworkPolicy {
        metadata: ObjectMeta {
            name: Some(format!("{name}-ingress")),
            namespace: Some(namespace.to_string()),
            labels: Some(named_labels(name)),
            ..ObjectMeta::default()
        },
        spec: Some(NetworkPolicySpec {
            pod_selector: Some(LabelSelector {
                match_labels: Some(named_name_labels(name)),
                ..LabelSelector::default()
            }),
            policy_types: Some(vec!["Ingress".to_string()]),
            ingress: Some(vec![NetworkPolicyIngressRule {
                from: Some(vec![
                    controller(controller_namespace),
                    peer(&[("component", "singleuser-server")]),
                ]),
                ports: Some(vec![NetworkPolicyPort {
                    port: Some(IntOrString::Int(PORT)),
                    protocol: Some("TCP".into()),
                    ..NetworkPolicyPort::default()
                }]),
            }]),
            egress: None,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_envoy_config_follows_the_namespace_and_the_base_domain() {
        let config = envoy_config(
            "data",
            "https://id.lab.example.org/realms/stardelt",
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs",
            "spark-connect",
            "groups",
            "stardelt-admins",
        );
        assert!(
            config.contains("spark-connect.data.svc.cluster.local"),
            "{config}"
        );
        assert!(
            config.contains("keycloak.data.svc.cluster.local"),
            "{config}"
        );
        assert!(
            config.contains("issuer: https://id.lab.example.org/realms/stardelt"),
            "{config}"
        );
        assert!(
            config.contains("audiences: [\"spark-connect\"]"),
            "{config}"
        );
        assert!(config.contains("cluster: keycloak"), "{config}");
        for absent in [
            "__NAMESPACE__",
            "__ISSUER_URL__",
            "__AUDIENCE__",
            "__JWKS_URI__",
            "__JWKS_CLUSTER__",
            "__JWKS_TLS_HOST__",
            "__GROUP_CLAIM__",
            "__ADMIN_GROUP__",
            ".stardelt.svc",
        ] {
            assert!(!config.contains(absent), "{absent} left in the document");
        }
    }

    #[test]
    fn the_envoy_config_carries_an_external_provider() {
        let config = envoy_config(
            "data",
            "https://login.example.com/tenant/v2.0",
            "https://login.example.com/tenant/v2.0/discovery/v2.0/keys",
            "api://stardelt",
            "roles",
            "platform-admins",
        );
        for expected in [
            "issuer: https://login.example.com/tenant/v2.0",
            "audiences: [\"api://stardelt\"]",
            "uri: https://login.example.com/tenant/v2.0/discovery/v2.0/keys",
            "path: [{ key: jwt_payload }, { key: roles }]",
            "exact: \"platform-admins\"",
            "cluster: jwks",
            "sni: login.example.com",
            "address: login.example.com, port_value: 443",
        ] {
            assert!(config.contains(expected), "{expected} missing:\n{config}");
        }
        for absent in ["id.", "realms/stardelt"] {
            assert!(!config.contains(absent), "{absent} left in the document");
        }
    }

    #[test]
    fn the_envoy_config_is_the_platform_manifest() {
        let manifest = include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../platform/manifests/spark-connect-auth.yaml"
        ));
        let document = manifest
            .split("\n---")
            .find(|document| document.contains("kind: ConfigMap"))
            .expect("the platform manifest's ConfigMap");
        let parsed: serde_yaml::Value =
            serde_yaml::from_str(document).expect("the ConfigMap document parses");
        let platform = parsed["data"]["envoy.yaml"]
            .as_str()
            .expect("data.envoy.yaml");
        // This is the "a copied script is a dependency" rule (#16 §7): the shipped document is
        // the platform manifest's, with the shared front's two parameters filled in and nothing
        // else changed. The split drops the file's final line break, so compare the content, not
        // that one byte.
        let shared = ENVOY_CONFIG
            .replace(
                "__UPSTREAM__",
                "spark-connect.__NAMESPACE__.svc.cluster.local",
            )
            .replace(
                "__GROUP_PRINCIPALS__",
                &group_principals(
                    "__GROUP_CLAIM__",
                    &["stardelt-users".to_string(), "__ADMIN_GROUP__".to_string()],
                ),
            );
        assert_eq!(
            platform
                .replace(
                    ".stardelt.svc.cluster.local",
                    ".__NAMESPACE__.svc.cluster.local"
                )
                .trim_end(),
            shared.trim_end()
        );
    }

    #[test]
    fn the_cluster_front_names_its_own_upstream_and_groups() {
        let config = envoy_config_for(
            "data",
            "spc-trial-server.data.svc.cluster.local",
            "https://id.lab.example.org/realms/stardelt",
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs",
            "spark-connect",
            "groups",
            &[
                "shop".to_string(),
                "visitors".to_string(),
                "stardelt-admins".to_string(),
            ],
        );
        assert!(
            config.contains("address: spc-trial-server.data.svc.cluster.local, port_value: 15002"),
            "{config}"
        );
        for group in ["shop", "visitors", "stardelt-admins"] {
            assert!(
                config.contains(&format!("string_match: {{ exact: \"{group}\" }}")),
                "{group} missing:\n{config}"
            );
        }
        for absent in [
            "__NAMESPACE__",
            "__UPSTREAM__",
            "__ISSUER_URL__",
            "__AUDIENCE__",
            "__JWKS_URI__",
            "__JWKS_CLUSTER__",
            "__JWKS_TLS_HOST__",
            "__GROUP_CLAIM__",
            "__GROUP_PRINCIPALS__",
            "spark-connect.data.svc.cluster.local",
        ] {
            assert!(!config.contains(absent), "{absent} left in the document");
        }
    }

    #[test]
    fn the_cluster_front_objects_carry_the_cluster_name() {
        let groups = ["shop".to_string()];
        let config = config_map_named(
            "spc-trial-auth",
            "data",
            "spc-trial-server.data.svc.cluster.local",
            "https://id.lab.example.org/realms/stardelt",
            "http://keycloak.data.svc.cluster.local:8080/realms/stardelt/protocol/openid-connect/certs",
            "spark-connect",
            "groups",
            &groups,
        );
        assert_eq!(config.metadata.name.as_deref(), Some("spc-trial-auth"));
        assert_eq!(
            config.metadata.labels.as_ref().expect("labels")["app.kubernetes.io/name"],
            "spc-trial-auth"
        );
        let data = config.data.as_ref().expect("data");
        assert!(
            data["envoy.yaml"].contains("spc-trial-server.data.svc.cluster.local"),
            "{}",
            data["envoy.yaml"]
        );

        let deployment = deployment_named("spc-trial-auth", "data", "spc-trial-auth");
        assert_eq!(deployment.metadata.name.as_deref(), Some("spc-trial-auth"));
        assert_eq!(
            deployment
                .spec
                .selector
                .match_labels
                .as_ref()
                .expect("selector")["app.kubernetes.io/name"],
            "spc-trial-auth"
        );
        let pod = deployment.spec.template.spec.expect("pod spec");
        assert_eq!(
            pod.volumes.expect("volumes")[0]
                .config_map
                .as_ref()
                .expect("config map")
                .name,
            "spc-trial-auth"
        );

        let service = service_named("spc-trial-auth", "data");
        assert_eq!(service.metadata.name.as_deref(), Some("spc-trial-auth"));
        assert_eq!(
            service
                .spec
                .as_ref()
                .expect("spec")
                .selector
                .as_ref()
                .expect("selector")["app.kubernetes.io/name"],
            "spc-trial-auth"
        );

        let policy = network_policy_named("spc-trial-auth", "data", "traefik");
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spc-trial-auth-ingress")
        );
        assert_eq!(
            policy
                .spec
                .as_ref()
                .expect("spec")
                .pod_selector
                .as_ref()
                .expect("pod selector")
                .match_labels
                .as_ref()
                .expect("labels")["app.kubernetes.io/name"],
            "spc-trial-auth"
        );

        for name in [
            config.metadata.name.as_deref(),
            deployment.metadata.name.as_deref(),
            service.metadata.name.as_deref(),
            policy.metadata.name.as_deref(),
        ] {
            assert_ne!(name, Some(NAME), "the shared front's name is not reused");
        }
    }

    #[test]
    fn the_deployment_runs_the_golden_envoy_image() {
        let deployment = deployment("data");
        let pod = deployment.spec.template.spec.expect("pod spec");
        let container = &pod.containers[0];
        assert_eq!(container.name, "envoy");
        assert_eq!(container.image.as_deref(), Some(envoy_image().as_str()));
        assert!(
            envoy_image()
                .ends_with("cfe1c570e72aa4207853a37bd1c32c808a0036a351b16f73732dcfd0e5775175")
        );
        assert_eq!(deployment.spec.replicas, Some(1));
    }

    #[test]
    fn the_service_and_the_policy_point_at_the_front() {
        let service = service("data");
        assert_eq!(service.metadata.name.as_deref(), Some(NAME));
        assert_eq!(service.metadata.namespace.as_deref(), Some("data"));
        let spec = service.spec.expect("service spec");
        assert_eq!(spec.type_.as_deref(), Some("ClusterIP"));
        assert_eq!(
            spec.selector.as_ref().expect("selector")["app.kubernetes.io/name"],
            NAME
        );
        let port = &spec.ports.expect("ports")[0];
        assert_eq!(port.name.as_deref(), Some("connect"));
        assert_eq!(port.port, PORT);
        assert_eq!(
            port.target_port,
            Some(IntOrString::String("connect".into()))
        );

        let policy = network_policy("data", "traefik");
        assert_eq!(
            policy.metadata.name.as_deref(),
            Some("spark-connect-auth-ingress")
        );
        let spec = policy.spec.expect("policy spec");
        assert_eq!(
            spec.pod_selector
                .as_ref()
                .expect("pod selector")
                .match_labels
                .as_ref()
                .expect("labels")["app.kubernetes.io/name"],
            NAME
        );
        let rules = spec.ingress.expect("ingress rules");
        assert_eq!(rules.len(), 1);
        let peers = rules[0].from.as_ref().expect("peers");
        assert_eq!(peers.len(), 2);
        assert_eq!(
            peers[0]
                .namespace_selector
                .as_ref()
                .expect("the ingress controller's namespace")
                .match_labels
                .as_ref()
                .expect("labels")["kubernetes.io/metadata.name"],
            "traefik"
        );
        assert_eq!(
            peers[1]
                .pod_selector
                .as_ref()
                .expect("pod selector")
                .match_labels
                .as_ref()
                .expect("labels")["component"],
            "singleuser-server"
        );
        let ports = rules[0].ports.as_ref().expect("ports");
        assert_eq!(ports.len(), 1);
        assert_eq!(ports[0].port, Some(IntOrString::Int(PORT)));
    }
}
