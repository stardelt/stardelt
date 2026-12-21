//! The `SparkCluster` kind (#1628 slice S4): Spark compute for the platform, a team or one
//! person — size, runtime, environment, Spark settings, idle stop and status — and the
//! driver ServiceAccount name its validation shares with the operator. The definitions
//! moved here byte for byte; the operator re-exports every name from `crd.rs` and
//! `spark.rs`, so `chart/crds/` and `schemas/` do not change.

use std::collections::BTreeMap;

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::connection_key_ref::ConnectionKeyRef;
use crate::pipeline::group_name_ok;

/// A Spark cluster's size class: three shapes an administrator picks instead of every number.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum SparkClusterSize {
    #[default]
    Small,
    Medium,
    Large,
}

/// The desired state of a `SparkCluster`. Start and Stop write it; the controller follows it.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "PascalCase")]
pub enum SparkClusterState {
    #[default]
    Stopped,
    Running,
}

/// Who owns a `SparkCluster`: a group, or as an exception one person.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct SparkClusterOwner {
    /// The Keycloak group whose members start, stop and use the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub group: Option<String>,
    /// One person's user name. The exception: prefer `group`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 128),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._@-]*$")
    )]
    pub user: Option<String>,
}

/// The pod shape of a driver or an executor. Absent fields follow the size class.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct SparkResources {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 16))]
    pub cores: Option<i32>,
    /// For example `4Gi`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^[1-9][0-9]*(Mi|Gi)$"))]
    pub memory: Option<String>,
}

/// One environment variable of the driver and executors: a literal value or a reference to a
/// `Connection` key, never both.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "has(self.value) != has(self.connectionRef)",
        "message": "set exactly one of value and connectionRef"
    }
]))]
pub struct SparkEnvVar {
    #[serde(rename = "name")]
    #[schemars(length(min = 1, max = 64), regex(pattern = r"^[A-Z_][A-Z0-9_]*$"))]
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 1024))]
    pub value: Option<String>,
    #[serde(
        default,
        rename = "connectionRef",
        skip_serializing_if = "Option::is_none"
    )]
    pub connection_ref: Option<ConnectionKeyRef>,
}

/// Admin-defined Spark compute for the platform, a team or one person: size, runtime, image,
/// environment, Spark settings and an idle stop. Started by hand, stopped when idle. This resource
/// carries the *desired* state (`Start`/`Stop` write `state`); the controller drives a
/// `SparkApplication` from it.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "SparkCluster",
    namespaced,
    status = "SparkClusterStatus",
    shortname = "spc",
    doc = "Spark compute for the platform, a team or one person: size, runtime, settings; started by hand, stopped when idle."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "has(self.owner.group) != has(self.owner.user)",
        "message": "set exactly one of owner.group and owner.user"
    },
    {
        "rule": "!has(self.image) || self.image.contains('@sha256:')",
        "message": "pin the image by digest"
    },
    {
        "rule": "!has(self.env) || self.env.all(e, self.env.exists_one(f, f.name == e.name))",
        "message": "each env var name may appear once in env"
    }
]))]
pub struct SparkClusterSpec {
    #[serde(
        default,
        rename = "displayName",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(max = 100))]
    pub display_name: Option<String>,
    pub owner: SparkClusterOwner,
    /// Groups that may USE the cluster in Nova — see it, connect to it and run work with it —
    /// and nothing else. Starting, stopping and changing it stay with `owner`. Absent means
    /// the owner's group only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 16),
        inner(
            length(min = 1, max = 64),
            regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
        )
    )]
    pub viewers: Vec<String>,
    #[serde(default)]
    pub size: SparkClusterSize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub driver: Option<SparkResources>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub executor: Option<SparkResources>,
    #[serde(
        default,
        rename = "maxExecutors",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(range(min = 0, max = 50))]
    pub max_executors: Option<i32>,
    /// The Spark and Python runtime, for example `spark-4.0-py3.12`.
    #[schemars(regex(pattern = r"^spark-[0-9]+\.[0-9]+-py3\.[0-9]+$"))]
    pub runtime: String,
    /// A custom image, pinned by digest so a tag cannot move under the cluster.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 512))]
    pub image: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 50))]
    pub env: Vec<SparkEnvVar>,
    /// Spark settings applied to the driver and the executors.
    #[serde(
        default,
        rename = "sparkConf",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    #[schemars(extend("maxProperties" = 100))]
    pub spark_conf: BTreeMap<String, String>,
    /// Minutes without a job before the cluster stops by itself. `0` means it never stops.
    #[serde(default = "default_idle_stop_minutes", rename = "idleStopMinutes")]
    #[schemars(range(min = 0, max = 1440))]
    pub idle_stop_minutes: i32,
    #[serde(default)]
    pub state: SparkClusterState,
}

fn default_idle_stop_minutes() -> i32 {
    60
}

impl SparkClusterSpec {
    /// The rules the schema enforces, repeated for the controller and the tests, plus the name
    /// (1 to 40 lower-case letters, digits and dashes, starting with a letter) and the
    /// `sparkConf` denylist: the settings the platform owns and a user must not override.
    pub fn validate(&self, name: &str) -> Result<(), String> {
        let bytes = name.as_bytes();
        let name_ok = !name.is_empty()
            && name.len() <= 40
            && bytes[0].is_ascii_lowercase()
            && bytes[bytes.len() - 1] != b'-'
            && bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
        if !name_ok {
            return Err(format!(
                "spark cluster name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        if self.owner.group.is_some() == self.owner.user.is_some() {
            return Err("set exactly one of owner.group and owner.user".to_string());
        }
        if let Some(group) = &self.owner.group
            && !cluster_driver_name_ok(group)
        {
            return Err(format!(
                "owner.group `{group}` would make the driver ServiceAccount `{}`, which is not a valid Kubernetes name: use lower-case letters, digits, '-' and '.', starting and ending with a letter or digit",
                cluster_driver_for(group)
            ));
        }
        if self.viewers.len() > 16 {
            return Err("viewers holds at most 16 groups".to_string());
        }
        if let Some(bad) = self.viewers.iter().find(|group| !group_name_ok(group)) {
            return Err(format!("viewers holds `{bad}`, which is not a group name"));
        }
        if let Some(display_name) = &self.display_name
            && display_name.len() > 100
        {
            return Err("displayName must be at most 100 characters".to_string());
        }
        for (what, resources) in [
            ("driver", self.driver.as_ref()),
            ("executor", self.executor.as_ref()),
        ] {
            let Some(resources) = resources else {
                continue;
            };
            if let Some(cores) = resources.cores
                && !(1..=16).contains(&cores)
            {
                return Err(format!("{what}.cores must be between 1 and 16"));
            }
            if let Some(memory) = &resources.memory
                && !memory_matches(memory)
            {
                return Err(format!("{what}.memory must look like `4Gi` or `512Mi`"));
            }
        }
        if let Some(max) = self.max_executors
            && !(0..=50).contains(&max)
        {
            return Err("maxExecutors must be between 0 and 50".to_string());
        }
        if !runtime_matches(&self.runtime) {
            return Err(format!(
                "runtime `{}` must look like `spark-4.0-py3.12`",
                self.runtime
            ));
        }
        if let Some(image) = &self.image {
            if image.len() > 512 {
                return Err("image must be at most 512 characters".to_string());
            }
            if !image.contains("@sha256:") {
                return Err("pin the image by digest".to_string());
            }
        }
        if self.env.len() > 50 {
            return Err("env must have at most 50 entries".to_string());
        }
        let mut seen = std::collections::BTreeSet::new();
        for var in &self.env {
            if !env_name_matches(&var.name) {
                return Err(format!(
                    "env name `{}` must be upper-case letters, digits and underscores, starting with a letter or underscore",
                    var.name
                ));
            }
            if !seen.insert(var.name.as_str()) {
                return Err(format!(
                    "each env var name may appear once in env: `{}` appears twice",
                    var.name
                ));
            }
            if var.value.is_some() == var.connection_ref.is_some() {
                return Err(format!(
                    "env `{}` must set exactly one of value and connectionRef",
                    var.name
                ));
            }
            if let Some(value) = &var.value
                && value.len() > 1024
            {
                return Err(format!(
                    "env `{}` value must be at most 1024 characters",
                    var.name
                ));
            }
        }
        if self.spark_conf.len() > 100 {
            return Err("sparkConf must have at most 100 entries".to_string());
        }
        for key in self.spark_conf.keys() {
            if managed_spark_conf_key(key) {
                return Err(format!("sparkConf key {key} is managed by the platform"));
            }
        }
        if !(0..=1440).contains(&self.idle_stop_minutes) {
            return Err("idleStopMinutes must be between 0 and 1440".to_string());
        }
        Ok(())
    }
}

fn memory_matches(memory: &str) -> bool {
    let Some(number) = memory
        .strip_suffix("Gi")
        .or_else(|| memory.strip_suffix("Mi"))
    else {
        return false;
    };
    !number.is_empty() && !number.starts_with('0') && number.bytes().all(|b| b.is_ascii_digit())
}

fn runtime_matches(runtime: &str) -> bool {
    let Some(rest) = runtime.strip_prefix("spark-") else {
        return false;
    };
    let Some((spark, python)) = rest.split_once("-py3.") else {
        return false;
    };
    let spark_ok = spark
        .split_once('.')
        .is_some_and(|(major, minor)| digits(major) && digits(minor));
    spark_ok && digits(python)
}

fn digits(value: &str) -> bool {
    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit())
}

fn env_name_matches(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && matches!(name.as_bytes()[0], b'A'..=b'Z' | b'_')
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

/// Settings the platform owns: the Kubernetes identity of the pods, the catalog credentials and
/// the object-store keys a `Connection` supplies. A user value here would break the isolation the
/// platform guarantees, so it is refused instead of ignored.
fn managed_spark_conf_key(key: &str) -> bool {
    key.starts_with("spark.kubernetes.authenticate.")
        || key == "spark.kubernetes.namespace"
        || key.contains("serviceAccount")
        || (key.starts_with("spark.hadoop.fs.s3a.") && key.contains("key"))
        || (key.starts_with("spark.sql.catalog.")
            && (key.contains("credential") || key.contains("token")))
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct SparkClusterStatus {
    /// `Stopped`, `Starting`, `Running`, `Stopping` or `Failed`.
    #[serde(default)]
    pub phase: String,
    /// The Spark Connect endpoint while the cluster runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(default, rename = "startedAt", skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(
        default,
        rename = "lastActivityAt",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_activity_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
    /// `metadata.name` of the ServiceAccount the driver runs as (`spark-cluster-driver` until
    /// #1100, then `spark-cluster-driver-<group>`).
    #[serde(
        default,
        rename = "driverServiceAccount",
        skip_serializing_if = "Option::is_none"
    )]
    pub driver_service_account: Option<String>,
    /// The catalog principal the driver's projected token becomes: `kubernetes~<ServiceAccount
    /// uid>` (#538, #493), the same form a ServicePrincipal records. Absent until the operator
    /// has applied the ServiceAccount.
    #[serde(
        default,
        rename = "workloadIdentity",
        skip_serializing_if = "Option::is_none"
    )]
    pub workload_identity: Option<String>,
}

/// The ServiceAccount a `SparkCluster`'s driver runs as (operator#773). Its own, because the
/// executor's `spark-executor` mounts no token and has no Role; the batch and stream drivers
/// are separate identities for the same reason (platform#1208, #1210).
pub const CLUSTER_DRIVER: &str = "spark-cluster-driver";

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
