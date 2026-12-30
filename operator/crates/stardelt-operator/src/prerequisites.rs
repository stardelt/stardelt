//! The non-Helm objects a Lakehouse needs (decision D17). Pure builders: they
//! return typed objects and touch no cluster; `controller.rs` applies them with
//! [`crate::objects`].

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use k8s_openapi::{
    api::{
        batch::v1::{CronJob, CronJobSpec, Job, JobSpec, JobTemplateSpec},
        core::v1::{
            Capabilities, ConfigMap, Container, EnvVar, EnvVarSource, Namespace,
            PodSecurityContext, PodSpec, PodTemplateSpec, SeccompProfile, Secret,
            SecretKeySelector, SecretVolumeSource, SecurityContext, Volume, VolumeMount,
        },
    },
    apimachinery::pkg::apis::meta::v1::OwnerReference,
};
use kube::core::{DynamicObject, ObjectMeta, TypeMeta};
use serde_json::json;

use crate::{crd::Profile, network_policy, objects::labels};

/// Secret every object-storage consumer reads (same keys as stardelt-platform).
pub const S3_SECRET: &str = "stardelt-s3-creds";
/// Secret holding the S3 identities JSON that the SeaweedFS gateway reads.
pub const S3_CONFIG_SECRET: &str = "seaweedfs-s3-config";
/// CloudNative-PG Cluster that stores the catalog.
pub const CATALOG_CLUSTER: &str = "lakekeeper-pg";
/// The CloudNativePG plugin that owns `ObjectStore` (barman-cloud).
const BARMAN_PLUGIN: &str = "barman-cloud.cloudnative-pg.io";
/// Default bucket when `spec.storage.bucket` is unset.
pub const DEFAULT_BUCKET: &str = "lakehouse";
/// Bootstrap script (accept terms, create the warehouse, refresh its credential).
pub const BOOTSTRAP_SCRIPT: &str = include_str!("lakekeeper_bootstrap.sh");

/// Name of the Iceberg warehouse in the catalog and of the Trino catalog in front of it.
/// `lakekeeper_bootstrap.sh` and `values/trino.yaml` hard-code the same word.
pub const WAREHOUSE: &str = "warehouse";

/// The aws-cli pod that creates the notebooks and archive buckets — the same digest `pg_dump.rs`
/// uses, so a re-pushed `2.17.0` tag cannot change one operator pod and not another.
pub const AWS_CLI_IMAGE: &str =
    "amazon/aws-cli:2.17.0@sha256:643507c10ada7964ca6157b3d799f030b90577643da9955d319a77399ed80d73";

/// The bootstrap Job's `curl`. The same digest as `platform/manifests/lakekeeper-bootstrap.yaml`,
/// so a re-pushed tag cannot change one and not the other.
pub const CURL_IMAGE: &str = "curlimages/curl:8.10.1@sha256:d9b4541e214bcd85196d6e92e2753ac6d0ea699f0af5741f8c6cccbfcf00ef4b";

/// A generated S3 key pair.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Keys {
    pub access_key: String,
    pub secret_key: String,
}

impl std::fmt::Debug for S3Keys {
    // Never print the secret.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Keys { .. }")
    }
}

fn random_hex(bytes: usize) -> Result<String, getrandom::Error> {
    let mut buf = vec![0u8; bytes];
    getrandom::fill(&mut buf)?;
    Ok(buf.iter().map(|b| format!("{b:02x}")).collect())
}

impl S3Keys {
    /// 20-character access key and 40-character secret key (hex).
    pub fn generate() -> Result<Self, getrandom::Error> {
        Ok(Self {
            access_key: random_hex(10)?,
            secret_key: random_hex(20)?,
        })
    }
}

/// `sts-signing-key`: the key the gateway signs STS session tokens with (`sts.signingKey`).
/// SeaweedFS reads it as base64 text; 64 hex characters are valid base64, so `random_hex`
/// is the generator and no dependency is added. Never printed, never rotated.
pub fn generate_sts_signing_key() -> Result<String, getrandom::Error> {
    random_hex(32)
}

/// The namespace the platform is installed into, with the `restricted` Pod Security floor
/// (#1096 question 5): no privilege escalation, `capabilities.drop: ["ALL"]`, seccomp
/// `RuntimeDefault`, non-root. Both install paths pass it; the operator path leaves the
/// chart's OPA bridge off and therefore renders no `opa` sidecar, which is the one container
/// the platform path patches (`scripts/lakekeeper-opa-security.sh` (new), #1361).
pub fn platform_namespace(name: &str) -> Namespace {
    Namespace {
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            labels: Some(BTreeMap::from([
                (
                    "app.kubernetes.io/part-of".to_string(),
                    "stardelt".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/enforce".to_string(),
                    "restricted".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/enforce-version".to_string(),
                    "latest".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/audit".to_string(),
                    "restricted".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/audit-version".to_string(),
                    "latest".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/warn".to_string(),
                    "restricted".to_string(),
                ),
                (
                    "pod-security.kubernetes.io/warn-version".to_string(),
                    "latest".to_string(),
                ),
            ])),
            ..Default::default()
        },
        ..Default::default()
    }
}

/// In-cluster S3 endpoint of the SeaweedFS gateway the operator installs.
pub fn s3_endpoint(namespace: &str) -> String {
    format!("http://seaweedfs-s3.{namespace}.svc.cluster.local:8333")
}

fn meta(name: &str, namespace: &str, lakehouse: &str, component: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.into()),
        namespace: Some(namespace.into()),
        labels: Some(labels(lakehouse, component)),
        ..Default::default()
    }
}

/// The `app.kubernetes.io/name` of the one-shot S3 bucket Jobs: the `seaweedfs-s3-ingress`
/// NetworkPolicy admits it on 8333 (stardelt/stardelt#4148).
pub const S3_BUCKET_INIT_NAME: &str = "s3-bucket-init";

fn s3_bucket_init_pod_metadata() -> ObjectMeta {
    ObjectMeta {
        labels: Some(BTreeMap::from([(
            "app.kubernetes.io/name".to_string(),
            S3_BUCKET_INIT_NAME.to_string(),
        )])),
        ..ObjectMeta::default()
    }
}

/// Metadata of an object that belongs to the platform rather than to a Lakehouse:
/// no `stardelt.io/lakehouse`, because identity is not scoped to one Lakehouse.
fn platform_meta(name: &str, namespace: &str, component: &str) -> ObjectMeta {
    ObjectMeta {
        name: Some(name.into()),
        namespace: Some(namespace.into()),
        labels: Some(BTreeMap::from([
            (
                "app.kubernetes.io/part-of".to_string(),
                "stardelt".to_string(),
            ),
            ("stardelt.io/component".to_string(), component.to_string()),
        ])),
        ..Default::default()
    }
}

fn string_data(pairs: &[(&str, String)]) -> Option<BTreeMap<String, String>> {
    Some(
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

/// `stardelt-s3-creds`: what Trino, Airflow, CNPG backups and the bootstrap Job read.
pub fn s3_creds_secret(
    lakehouse: &str,
    namespace: &str,
    bucket: &str,
    keys: &S3Keys,
    sts_signing_key: &str,
) -> Secret {
    Secret {
        metadata: meta(S3_SECRET, namespace, lakehouse, "seaweedfs"),
        type_: Some("Opaque".into()),
        string_data: string_data(&[
            ("access-key", keys.access_key.clone()),
            ("secret-key", keys.secret_key.clone()),
            ("sts-signing-key", sts_signing_key.to_string()),
            ("endpoint", s3_endpoint(namespace)),
            ("bucket", bucket.to_string()),
            ("region", "us-east-1".to_string()),
        ]),
        ..Default::default()
    }
}

/// `seaweedfs-s3-config`: the same key pair as the gateway's S3 identity.
/// The same document is read twice by the gateway: `-config` for `identities`,
/// `-iam.config` for the IAM half (stardelt/stardelt#256).
pub fn seaweedfs_config_secret(
    lakehouse: &str,
    namespace: &str,
    keys: &S3Keys,
    sts_signing_key: &str,
) -> Secret {
    let document = json!({
        "identities": [{
            "name": "stardelt",
            "credentials": [{"accessKey": keys.access_key, "secretKey": keys.secret_key}],
            "actions": ["Admin", "Read", "Write"],
        }],
        "sts": {"signingKey": sts_signing_key},
        "policy": {"storeType": "memory", "defaultEffect": "Deny"},
        "policies": [{
            "name": "stardelt-all",
            "document": {
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Action": ["s3:*"],
                    "Resource": ["arn:aws:s3:::*"],
                }],
            },
        }],
        "roles": [{
            "roleName": "stardelt",
            "roleArn": "arn:aws:iam::000000000000:role/stardelt",
            "trustPolicy": {
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Allow",
                    "Principal": {"AWS": "*"},
                    "Action": ["sts:AssumeRole"],
                }],
            },
            "attachedPolicies": ["stardelt-all"],
        }],
    });
    Secret {
        metadata: meta(S3_CONFIG_SECRET, namespace, lakehouse, "seaweedfs"),
        type_: Some("Opaque".into()),
        string_data: string_data(&[("seaweedfs_s3_config", document.to_string())]),
        ..Default::default()
    }
}

/// True when a `seaweedfs_s3_config` document already carries the IAM half.
pub fn config_document_has_sts(document: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(document)
        .map(|v| v.get("sts").is_some())
        .unwrap_or(false)
}

/// True when the document's first identity uses `access_key` — i.e. this operator wrote it.
pub fn config_document_names_identity(document: &str, access_key: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(document)
        .ok()
        .and_then(|v| {
            v["identities"][0]["credentials"][0]["accessKey"]
                .as_str()
                .map(str::to_owned)
        })
        .is_some_and(|key| key == access_key)
}

/// The CloudNative-PG `Cluster` for the catalog (single instance, like the platform manifest).
pub fn catalog_cluster(lakehouse: &str, namespace: &str, profile: Profile) -> DynamicObject {
    let size = match profile {
        Profile::Starter | Profile::Demo => "2Gi",
        Profile::Enterprise | Profile::Full | Profile::Airgap => "10Gi",
    };
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: meta(CATALOG_CLUSTER, namespace, lakehouse, "lakekeeper"),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:17.12-system-trixie@sha256:2c450a191ca6ca0bf199b048dc17510aa22428560e1efe419bad040cc1105ad5",
            "storage": {"size": size},
            "plugins": continuous_backup(CATALOG_CLUSTER),
            "bootstrap": {"initdb": {"database": "lakekeeper", "owner": "lakekeeper"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "256Mi"},
                "limits": {"cpu": "1", "memory": "512Mi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The continuous backup of a platform database. The form is the barman-cloud plugin
/// (CloudNativePG 1.32.0 removes `spec.backup.barmanObjectStore`); the plugin reads the
/// `ObjectStore` named here, rendered by [`barman_cloud_object_stores`] in the same namespace.
/// No `retentionPolicy` here: CloudNativePG warns that it is inert under a plugin, and the
/// store carries the same 14 days.
fn continuous_backup(cluster: &str) -> serde_json::Value {
    json!([{
        "name": BARMAN_PLUGIN,
        "enabled": true,
        "isWALArchiver": true,
        "parameters": {"barmanObjectName": format!("{cluster}-backups")},
    }])
}

/// The CloudNative-PG `Cluster` that stores Keycloak's state (realms, users, sessions),
/// for `identity.mode: platform`. Mirrors `manifests/keycloak.yaml` in stardelt-platform.
pub fn keycloak_pg_cluster(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: platform_meta("keycloak-pg", namespace, "keycloak-pg"),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28",
            "storage": {"size": "1Gi"},
            "plugins": continuous_backup("keycloak-pg"),
            "bootstrap": {"initdb": {"database": "keycloak", "owner": "keycloak"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "128Mi"},
                "limits": {"cpu": "500m", "memory": "256Mi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The daily base backup of the identity database. Mirrors the platform manifest.
pub fn keycloak_pg_backup(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: platform_meta("keycloak-pg-daily", namespace, "keycloak-pg"),
        data: json!({"spec": {
            "schedule": "0 45 2 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": "keycloak-pg"},
        }}),
    }
}

/// The CloudNative-PG `Cluster` of the catalog's permission store (O5). Mirrors
/// `stardelt-platform/manifests/openfga-pg.yaml`.
pub fn openfga_pg_cluster(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: platform_meta("openfga-pg", namespace, "openfga-pg"),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28",
            "storage": {"size": "1Gi"},
            "plugins": continuous_backup("openfga-pg"),
            "bootstrap": {"initdb": {"database": "openfga", "owner": "openfga"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "256Mi"},
                "limits": {"cpu": "1", "memory": "2Gi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The daily base backup of the permission store; same window as the catalog's.
pub fn openfga_pg_backup(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: platform_meta("openfga-pg-daily", namespace, "openfga-pg"),
        data: json!({"spec": {
            "schedule": "0 30 2 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": "openfga-pg"},
        }}),
    }
}

/// The daily base backup of the catalog database. Mirrors the platform manifest.
pub fn catalog_pg_backup(lakehouse: &str, namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: meta("lakekeeper-pg-daily", namespace, lakehouse, "lakekeeper"),
        data: json!({"spec": {
            "schedule": "0 30 2 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": CATALOG_CLUSTER},
        }}),
    }
}

/// The barman-cloud `ObjectStore`s, one per platform database (platform#1234, the operator twin):
/// the plugin form of each `Cluster`'s backup configuration. The destination path, the credentials
/// Secret, the gzip settings and the 14-day retention are the same values the native
/// `barmanObjectStore` blocks carried ([`continuous_backup`]); the plugin writes under
/// `s3://backups/<cluster>/` as well, so both forms continue the same archive chain. Every platform
/// `Cluster` names one, through [`continuous_backup`].
pub fn barman_cloud_object_stores(namespace: &str) -> Vec<DynamicObject> {
    [
        "nova-pg",
        "lakekeeper-pg",
        "openfga-pg",
        "keycloak-pg",
        "superset-pg",
        "airflow-pg",
    ]
    .iter()
    .map(|cluster| barman_cloud_object_store(namespace, cluster))
    .collect()
}

fn barman_cloud_object_store(namespace: &str, cluster: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "barmancloud.cnpg.io/v1".into(),
            kind: "ObjectStore".into(),
        }),
        metadata: platform_meta(&format!("{cluster}-backups"), namespace, cluster),
        data: json!({"spec": {
            "retentionPolicy": "14d",
            "configuration": {
                "destinationPath": "s3://backups/",
                "endpointURL": s3_endpoint(namespace),
                "s3Credentials": {
                    "accessKeyId": {"name": S3_SECRET, "key": "access-key"},
                    "secretAccessKey": {"name": S3_SECRET, "key": "secret-key"},
                    "region": {"name": S3_SECRET, "key": "region"},
                },
                "wal": {"compression": "gzip", "maxParallel": 2},
                "data": {"compression": "gzip"},
            },
        }}),
    }
}

/// CloudNative-PG `Cluster` that stores Nova's state (saved queries, settings, the query log).
pub const NOVA_CLUSTER: &str = "nova-pg";
/// CloudNative-PG `Cluster` that stores Superset's metadata (dashboards, charts, datasets, saved
/// queries, platform#3275 slice a).
pub const SUPERSET_CLUSTER: &str = "superset-pg";
/// CloudNative-PG `Cluster` that stores Airflow's metadata (run history, users, platform#3275
/// slice a).
pub const AIRFLOW_CLUSTER: &str = "airflow-pg";

/// The CloudNative-PG `Cluster` of Nova: a database of its own, so Nova never shares one with the
/// catalog or the identity provider. Mirrors `manifests/nova-pg.yaml` in stardelt-platform,
/// including its three hardening settings: the PostgreSQL image is pinned (an apply must not
/// track the CloudNative-PG default and start a major upgrade), `max_connections` is 150 (the
/// default 100 was filled by clients stuck in authentication during an outage) and the startup
/// probe tolerates a long recovery. CloudNative-PG generates Secret `nova-pg-app`; its `uri` key
/// is the complete URL that `NOVA_DATABASE_URL` reads.
pub fn nova_pg_cluster(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: platform_meta(NOVA_CLUSTER, namespace, NOVA_CLUSTER),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28",
            "storage": {"size": "1Gi"},
            "plugins": continuous_backup(NOVA_CLUSTER),
            "bootstrap": {"initdb": {"database": "nova", "owner": "nova"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "256Mi"},
                "limits": {"cpu": "500m", "memory": "2Gi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The daily base backup of Nova's database, 15 minutes after the identity database
/// (`0 45 2`) and 30 after the catalog's, as in the platform manifest.
pub fn nova_pg_backup(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: platform_meta("nova-pg-daily", namespace, NOVA_CLUSTER),
        data: json!({"spec": {
            "schedule": "0 0 3 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": NOVA_CLUSTER},
        }}),
    }
}

/// The CloudNative-PG `Cluster` of Superset's metadata database. Mirrors
/// `manifests/superset-pg.yaml` in stardelt-platform: CloudNative-PG generates Secret
/// `superset-pg-app`; its `password` key is the password the chart reads. Its `uri` key names
/// the cluster's own database.
pub fn superset_pg_cluster(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: platform_meta(SUPERSET_CLUSTER, namespace, SUPERSET_CLUSTER),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28",
            "storage": {"size": "1Gi"},
            "plugins": continuous_backup(SUPERSET_CLUSTER),
            "bootstrap": {"initdb": {"database": "superset", "owner": "superset"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "256Mi"},
                "limits": {"cpu": "500m", "memory": "2Gi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The daily base backup of Superset's database, 15 minutes after Nova's (`0 0 3`), as in the
/// platform manifest.
pub fn superset_pg_backup(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: platform_meta("superset-pg-daily", namespace, SUPERSET_CLUSTER),
        data: json!({"spec": {
            "schedule": "0 15 3 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": SUPERSET_CLUSTER},
        }}),
    }
}

/// The CloudNative-PG `Cluster` of Airflow's metadata database. Mirrors
/// `manifests/airflow-pg.yaml` in stardelt-platform: CloudNative-PG generates Secret
/// `airflow-pg-app`; its `uri` key is the complete connection URL the chart reads.
pub fn airflow_pg_cluster(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "Cluster".into(),
        }),
        metadata: platform_meta(AIRFLOW_CLUSTER, namespace, AIRFLOW_CLUSTER),
        data: json!({"spec": {
            "instances": 1,
            "imageName": "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28",
            "storage": {"size": "1Gi"},
            "plugins": continuous_backup(AIRFLOW_CLUSTER),
            "bootstrap": {"initdb": {"database": "airflow", "owner": "airflow"}},
            "resources": {
                "requests": {"cpu": "50m", "memory": "256Mi"},
                "limits": {"cpu": "500m", "memory": "2Gi"},
            },
            "postgresql": {"parameters": {"max_connections": "150"}},
            "probes": {"startup": {"failureThreshold": 120}},
        }}),
    }
}

/// The daily base backup of Airflow's database, 15 minutes after Superset's (`0 15 3`), as in
/// the platform manifest.
pub fn airflow_pg_backup(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "postgresql.cnpg.io/v1".into(),
            kind: "ScheduledBackup".into(),
        }),
        metadata: platform_meta("airflow-pg-daily", namespace, AIRFLOW_CLUSTER),
        data: json!({"spec": {
            "schedule": "0 30 3 * * *",
            "immediate": true,
            "backupOwnerReference": "self",
            "method": "plugin",
            "pluginConfiguration": {"name": BARMAN_PLUGIN},
            "cluster": {"name": AIRFLOW_CLUSTER},
        }}),
    }
}

/// Where the object store of a Lakehouse is, as recorded in Secret `stardelt-s3-creds`
/// (written by the operator for `seaweedfs`, by the user for `byoS3`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Location {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
}

/// Name of the discovery ConfigMap of a Lakehouse.
pub fn discovery_config_map_name(lakehouse: &str) -> String {
    format!("{lakehouse}-discovery")
}

/// `<lakehouse>-discovery`: the connection contract of a Lakehouse. Consumers (notebooks,
/// jobs, dashboards, external tools) read these keys instead of hard-coding hostnames.
/// The URLs are fully qualified, so they resolve from any namespace. No credentials:
/// those stay in Secret `stardelt-s3-creds`. `trino_url` comes from `identity::trino_url`:
/// the HTTPS listener when Trino authenticates, the plain endpoint otherwise.
pub fn discovery_config_map(
    lakehouse: &str,
    namespace: &str,
    s3: &S3Location,
    trino_url: &str,
    owner: OwnerReference,
) -> ConfigMap {
    let mut metadata = meta(
        &discovery_config_map_name(lakehouse),
        namespace,
        lakehouse,
        "discovery",
    );
    metadata.owner_references = Some(vec![owner]);
    ConfigMap {
        metadata,
        data: string_data(&[
            ("lakehouse", lakehouse.to_string()),
            (
                "catalogUri",
                format!("http://lakekeeper.{namespace}.svc.cluster.local:8181/catalog"),
            ),
            ("warehouse", WAREHOUSE.to_string()),
            ("s3Endpoint", s3.endpoint.clone()),
            ("s3Bucket", s3.bucket.clone()),
            ("s3Region", s3.region.clone()),
            ("trinoUrl", trino_url.to_string()),
            ("trinoCatalog", WAREHOUSE.to_string()),
        ]),
        ..Default::default()
    }
}

/// Name of the bootstrap Job. It changes when the access key, bucket, endpoint or
/// script change, so a rotated key or a new script gets a fresh Job (Job specs are
/// immutable).
fn bootstrap_job_name_for(keys: &S3Keys, bucket: &str, endpoint: &str, script: &str) -> String {
    let mut hasher = DefaultHasher::new();
    (&keys.access_key, bucket, endpoint, script).hash(&mut hasher);
    format!("lakekeeper-bootstrap-{:08x}", hasher.finish() as u32)
}

/// [`bootstrap_job_name_for`] for the embedded script.
pub fn bootstrap_job_name(keys: &S3Keys, bucket: &str, endpoint: &str) -> String {
    bootstrap_job_name_for(keys, bucket, endpoint, BOOTSTRAP_SCRIPT)
}

fn secret_env(name: &str, key: &str) -> EnvVar {
    EnvVar {
        name: name.into(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: S3_SECRET.into(),
                key: key.into(),
                optional: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Bucket for published notebooks (Nova's publish route writes a new object version per publish,
/// so the bucket must keep versions). SeaweedFS' chart can create a bucket but not switch
/// versioning on, so [`notebooks_bucket_job`] does both and keeps executed run copies under
/// `_runs/` for 30 days.
pub const NOTEBOOKS_BUCKET: &str = "notebooks";
/// Creates [`NOTEBOOKS_BUCKET`], turns versioning on and keeps executed run copies under `_runs/`
/// for 30 days (idempotent).
pub const NOTEBOOKS_BUCKET_SCRIPT: &str = include_str!("notebooks_bucket.sh");

fn notebooks_bucket_job_name_for(endpoint: &str, script: &str) -> String {
    let mut hasher = DefaultHasher::new();
    (NOTEBOOKS_BUCKET, endpoint, script).hash(&mut hasher);
    format!("notebooks-bucket-{:08x}", hasher.finish() as u32)
}

/// Name of the notebooks-bucket Job. It changes when the endpoint or the script changes: a Job
/// spec is immutable, and a changed script must run again to reach an existing bucket.
pub fn notebooks_bucket_job_name(endpoint: &str) -> String {
    notebooks_bucket_job_name_for(endpoint, NOTEBOOKS_BUCKET_SCRIPT)
}

/// The Job that creates the versioned notebooks bucket with the AWS CLI, against the object store
/// of the Lakehouse, with its credentials from Secret `stardelt-s3-creds`, and keeps executed run
/// copies under `_runs/` for 30 days. Mirrors `scripts/create-notebooks-bucket.sh` in
/// stardelt-platform.
pub fn notebooks_bucket_job(
    lakehouse: &str,
    namespace: &str,
    name: &str,
    owner: OwnerReference,
) -> Job {
    let mut metadata = meta(name, namespace, lakehouse, "notebooks-bucket");
    metadata.owner_references = Some(vec![owner]);
    Job {
        metadata,
        spec: Some(JobSpec {
            ttl_seconds_after_finished: Some(600),
            backoff_limit: Some(4),
            template: PodTemplateSpec {
                metadata: Some(s3_bucket_init_pod_metadata()),
                spec: Some(PodSpec {
                    restart_policy: Some("OnFailure".into()),
                    automount_service_account_token: Some(false),
                    security_context: Some(archive_pod_security_context()),
                    containers: vec![Container {
                        name: "bucket".into(),
                        image: Some(AWS_CLI_IMAGE.into()),
                        command: Some(vec!["sh".into(), "-c".into()]),
                        args: Some(vec![NOTEBOOKS_BUCKET_SCRIPT.to_string()]),
                        env: Some(vec![
                            EnvVar {
                                name: "BUCKET".into(),
                                value: Some(NOTEBOOKS_BUCKET.into()),
                                ..Default::default()
                            },
                            secret_env("AWS_ACCESS_KEY_ID", "access-key"),
                            secret_env("AWS_SECRET_ACCESS_KEY", "secret-key"),
                            secret_env("AWS_ENDPOINT_URL", "endpoint"),
                            secret_env("AWS_DEFAULT_REGION", "region"),
                            EnvVar {
                                name: "HOME".into(),
                                value: Some("/tmp".into()),
                                ..Default::default()
                            },
                        ]),
                        security_context: Some(SecurityContext {
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                add: None,
                            }),
                            seccomp_profile: Some(SeccompProfile {
                                type_: "RuntimeDefault".into(),
                                localhost_profile: None,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The bucket of the volumes gateway (#92): the files of every Volume, plain and unversioned.
pub const VOLUMES_BUCKET: &str = "volumes";
/// Creates [`VOLUMES_BUCKET`] (idempotent; no versioning).
pub const VOLUMES_BUCKET_SCRIPT: &str = include_str!("volumes_bucket.sh");

fn volumes_bucket_job_name_for(endpoint: &str, script: &str) -> String {
    let mut hasher = DefaultHasher::new();
    (VOLUMES_BUCKET, endpoint, script).hash(&mut hasher);
    format!("volumes-bucket-{:08x}", hasher.finish() as u32)
}

/// Name of the volumes-bucket Job. It changes when the endpoint or the script changes.
pub fn volumes_bucket_job_name(endpoint: &str) -> String {
    volumes_bucket_job_name_for(endpoint, VOLUMES_BUCKET_SCRIPT)
}

/// The Job that creates the plain volumes bucket with the AWS CLI, against the object store
/// of the Lakehouse, with its credentials from Secret `stardelt-s3-creds`.
pub fn volumes_bucket_job(
    lakehouse: &str,
    namespace: &str,
    name: &str,
    owner: OwnerReference,
) -> Job {
    let mut metadata = meta(name, namespace, lakehouse, "volumes-bucket");
    metadata.owner_references = Some(vec![owner]);
    Job {
        metadata,
        spec: Some(JobSpec {
            ttl_seconds_after_finished: Some(600),
            backoff_limit: Some(4),
            template: PodTemplateSpec {
                metadata: Some(s3_bucket_init_pod_metadata()),
                spec: Some(PodSpec {
                    restart_policy: Some("OnFailure".into()),
                    automount_service_account_token: Some(false),
                    security_context: Some(archive_pod_security_context()),
                    containers: vec![Container {
                        name: "bucket".into(),
                        image: Some(AWS_CLI_IMAGE.into()),
                        command: Some(vec!["sh".into(), "-c".into()]),
                        args: Some(vec![VOLUMES_BUCKET_SCRIPT.to_string()]),
                        env: Some(vec![
                            EnvVar {
                                name: "BUCKET".into(),
                                value: Some(VOLUMES_BUCKET.into()),
                                ..Default::default()
                            },
                            secret_env("AWS_ACCESS_KEY_ID", "access-key"),
                            secret_env("AWS_SECRET_ACCESS_KEY", "secret-key"),
                            secret_env("AWS_ENDPOINT_URL", "endpoint"),
                            secret_env("AWS_DEFAULT_REGION", "region"),
                            EnvVar {
                                name: "HOME".into(),
                                value: Some("/tmp".into()),
                                ..Default::default()
                            },
                        ]),
                        security_context: Some(SecurityContext {
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                add: None,
                            }),
                            seccomp_profile: Some(SeccompProfile {
                                type_: "RuntimeDefault".into(),
                                localhost_profile: None,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Destination of the object-store archive: a copy of the live bucket outside itself
/// (`design/operator-parity.md`, O8; platform#462). Append-only — the sync never deletes.
pub const ARCHIVE_BUCKET: &str = "lakehouse-backup";
/// Creates [`ARCHIVE_BUCKET`] (idempotent; no versioning).
pub const ARCHIVE_BUCKET_SCRIPT: &str = include_str!("archive_bucket.sh");
/// The nightly archive CronJob.
pub const ARCHIVE_JOB: &str = "lakehouse-backup";

/// Name of the archive-bucket Job. It changes when the endpoint changes, because a Job spec is
/// immutable and a new object store needs the bucket again (same rule as
/// [`notebooks_bucket_job_name`], line 385).
pub fn archive_bucket_job_name(endpoint: &str) -> String {
    let mut hasher = DefaultHasher::new();
    (ARCHIVE_BUCKET, endpoint).hash(&mut hasher);
    format!("archive-bucket-{:08x}", hasher.finish() as u32)
}

/// Pod Security `restricted` for the two aws-cli Jobs (platform#1096 question 5): the
/// image runs as root by default. 65534 with HOME=/tmp is measured for `aws s3 sync`
/// against the platform's store (2026-11-13); HOME is set on the containers below.
fn archive_pod_security_context() -> PodSecurityContext {
    PodSecurityContext {
        run_as_non_root: Some(true),
        run_as_user: Some(65534),
        run_as_group: Some(65534),
        seccomp_profile: Some(SeccompProfile {
            type_: "RuntimeDefault".into(),
            localhost_profile: None,
        }),
        ..Default::default()
    }
}

/// The Job that creates the archive destination bucket.
pub fn archive_bucket_job(
    lakehouse: &str,
    namespace: &str,
    name: &str,
    owner: OwnerReference,
) -> Job {
    let mut metadata = meta(name, namespace, lakehouse, "archive-bucket");
    metadata.owner_references = Some(vec![owner]);
    Job {
        metadata,
        spec: Some(JobSpec {
            ttl_seconds_after_finished: Some(600),
            backoff_limit: Some(4),
            template: PodTemplateSpec {
                metadata: Some(s3_bucket_init_pod_metadata()),
                spec: Some(PodSpec {
                    restart_policy: Some("OnFailure".into()),
                    automount_service_account_token: Some(false),
                    security_context: Some(archive_pod_security_context()),
                    containers: vec![Container {
                        name: "bucket".into(),
                        image: Some(AWS_CLI_IMAGE.into()),
                        command: Some(vec!["sh".into(), "-c".into()]),
                        args: Some(vec![ARCHIVE_BUCKET_SCRIPT.to_string()]),
                        env: Some(vec![
                            EnvVar {
                                name: "BUCKET".into(),
                                value: Some(ARCHIVE_BUCKET.into()),
                                ..Default::default()
                            },
                            secret_env("AWS_ACCESS_KEY_ID", "access-key"),
                            secret_env("AWS_SECRET_ACCESS_KEY", "secret-key"),
                            secret_env("AWS_ENDPOINT_URL", "endpoint"),
                            secret_env("AWS_DEFAULT_REGION", "region"),
                            EnvVar {
                                name: "HOME".into(),
                                value: Some("/tmp".into()),
                                ..Default::default()
                            },
                        ]),
                        security_context: Some(SecurityContext {
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                add: None,
                            }),
                            seccomp_profile: Some(SeccompProfile {
                                type_: "RuntimeDefault".into(),
                                localhost_profile: None,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

pub fn archive_cron_job(namespace: &str, lakehouse: &str) -> CronJob {
    let metadata = meta(ARCHIVE_JOB, namespace, lakehouse, "lakehouse-backup");
    let mut pod_metadata = metadata.clone();
    pod_metadata
        .labels
        .get_or_insert_with(BTreeMap::new)
        .insert(
            "app.kubernetes.io/name".to_string(),
            ARCHIVE_JOB.to_string(),
        );
    let script = "echo \"› source:      s3://${SOURCE_BUCKET}\"\necho \"› destination: s3://${DEST_BUCKET}\"\nexec aws s3 sync \"s3://${SOURCE_BUCKET}\" \"s3://${DEST_BUCKET}\" --endpoint-url \"${AWS_ENDPOINT_URL}\" --no-progress\n";
    CronJob {
        metadata: metadata.clone(),
        spec: CronJobSpec {
            schedule: "15 3 * * *".into(),
            concurrency_policy: Some("Forbid".into()),
            successful_jobs_history_limit: Some(3),
            failed_jobs_history_limit: Some(3),
            starting_deadline_seconds: None,
            suspend: None,
            time_zone: None,
            job_template: JobTemplateSpec {
                metadata: None,
                spec: Some(JobSpec {
                    backoff_limit: Some(1),
                    template: PodTemplateSpec {
                        metadata: Some(pod_metadata),
                        spec: Some(PodSpec {
                            restart_policy: Some("Never".into()),
                            automount_service_account_token: Some(false),
                            security_context: Some(archive_pod_security_context()),
                            containers: vec![Container {
                                name: "s3-sync".into(),
                                image: Some(AWS_CLI_IMAGE.into()),
                                command: Some(vec!["/bin/sh".into(), "-ec".into()]),
                                args: Some(vec![script.to_string()]),
                                env: Some(vec![
                                    secret_env("AWS_ENDPOINT_URL", "endpoint"),
                                    secret_env("AWS_ACCESS_KEY_ID", "access-key"),
                                    secret_env("AWS_SECRET_ACCESS_KEY", "secret-key"),
                                    secret_env("AWS_DEFAULT_REGION", "region"),
                                    secret_env("SOURCE_BUCKET", "bucket"),
                                    EnvVar {
                                        name: "DEST_BUCKET".into(),
                                        value: Some(ARCHIVE_BUCKET.into()),
                                        ..Default::default()
                                    },
                                    EnvVar {
                                        name: "HOME".into(),
                                        value: Some("/tmp".into()),
                                        ..Default::default()
                                    },
                                ]),
                                resources: Some(k8s_openapi::api::core::v1::ResourceRequirements {
                                    requests: Some(
                                        [
                                            (
                                                "cpu".into(),
                                                k8s_openapi::apimachinery::pkg::api::resource::Quantity("50m".into()),
                                            ),
                                            (
                                                "memory".into(),
                                                k8s_openapi::apimachinery::pkg::api::resource::Quantity("128Mi".into()),
                                            ),
                                        ]
                                        .into_iter()
                                        .collect(),
                                    ),
                                    limits: Some(
                                        [
                                            (
                                                "cpu".into(),
                                                k8s_openapi::apimachinery::pkg::api::resource::Quantity("1".into()),
                                            ),
                                            (
                                                "memory".into(),
                                                k8s_openapi::apimachinery::pkg::api::resource::Quantity("512Mi".into()),
                                            ),
                                        ]
                                        .into_iter()
                                        .collect(),
                                    ),
                                    ..Default::default()
                                }),
                                security_context: Some(SecurityContext {
                                    allow_privilege_escalation: Some(false),
                                    capabilities: Some(Capabilities {
                                        drop: Some(vec!["ALL".into()]),
                                        add: None,
                                    }),
                                    seccomp_profile: Some(SeccompProfile {
                                        type_: "RuntimeDefault".into(),
                                        localhost_profile: None,
                                    }),
                                    ..Default::default()
                                }),
                                ..Default::default()
                            }],
                            ..Default::default()
                        }),
                    },
                    ..Default::default()
                }),
            },
        },
        status: None,
    }
}

/// The Job that bootstraps Lakekeeper and creates or refreshes the `warehouse`.
pub fn bootstrap_job(lakehouse: &str, namespace: &str, name: &str, owner: OwnerReference) -> Job {
    let mut metadata = meta(name, namespace, lakehouse, "lakekeeper-bootstrap");
    metadata.owner_references = Some(vec![owner]);
    Job {
        metadata,
        spec: Some(JobSpec {
            ttl_seconds_after_finished: Some(600),
            backoff_limit: Some(4),
            template: PodTemplateSpec {
                metadata: Some(ObjectMeta {
                    labels: Some(BTreeMap::from([(
                        network_policy::BOOTSTRAP_POD_LABEL.to_string(),
                        network_policy::BOOTSTRAP_POD_VALUE.to_string(),
                    )])),
                    ..ObjectMeta::default()
                }),
                spec: Some(PodSpec {
                    restart_policy: Some("OnFailure".into()),
                    automount_service_account_token: Some(false),
                    security_context: Some(archive_pod_security_context()),
                    containers: vec![Container {
                        name: "bootstrap".into(),
                        image: Some(CURL_IMAGE.into()),
                        command: Some(vec!["/bin/sh".into(), "-c".into()]),
                        args: Some(vec![BOOTSTRAP_SCRIPT.to_string()]),
                        volume_mounts: Some(vec![
                            VolumeMount {
                                name: "catalog-principal".into(),
                                mount_path: "/var/run/secrets/catalog-principal".into(),
                                read_only: Some(true),
                                ..VolumeMount::default()
                            },
                            VolumeMount {
                                name: "catalog-trino".into(),
                                mount_path: "/var/run/secrets/catalog-trino".into(),
                                read_only: Some(true),
                                ..VolumeMount::default()
                            },
                        ]),
                        env: Some(vec![
                            EnvVar {
                                name: "LK".into(),
                                value: Some("http://lakekeeper:8181".into()),
                                ..Default::default()
                            },
                            secret_env("S3_ENDPOINT", "endpoint"),
                            secret_env("S3_BUCKET", "bucket"),
                            secret_env("S3_REGION", "region"),
                            secret_env("S3_ACCESS_KEY", "access-key"),
                            secret_env("S3_SECRET_KEY", "secret-key"),
                        ]),
                        security_context: Some(SecurityContext {
                            allow_privilege_escalation: Some(false),
                            capabilities: Some(Capabilities {
                                drop: Some(vec!["ALL".into()]),
                                add: None,
                            }),
                            seccomp_profile: Some(SeccompProfile {
                                type_: "RuntimeDefault".into(),
                                localhost_profile: None,
                            }),
                            ..Default::default()
                        }),
                        ..Default::default()
                    }],
                    volumes: Some(vec![
                        Volume {
                            name: "catalog-principal".into(),
                            secret: Some(SecretVolumeSource {
                                secret_name: Some("sp-catalog-operator".into()),
                                optional: Some(true),
                                ..SecretVolumeSource::default()
                            }),
                            ..Volume::default()
                        },
                        Volume {
                            name: "catalog-trino".into(),
                            secret: Some(SecretVolumeSource {
                                secret_name: Some("sp-catalog-trino".into()),
                                optional: Some(true),
                                ..SecretVolumeSource::default()
                            }),
                            ..Volume::default()
                        },
                    ]),
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[cfg(test)]
#[path = "prerequisites_tests.rs"]
mod tests;
