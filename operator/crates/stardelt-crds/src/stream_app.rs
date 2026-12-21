//! The `StreamApp` kind (#1628 slice S4): a Kafka topic in, an Iceberg table out — its
//! validation and status — plus the `DeletionPolicy` it shares with the `Lakehouse`. The
//! definitions moved here byte for byte; the operator re-exports every name from `crd.rs`,
//! so `chart/crds/` and `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::pipeline::group_name_ok;

/// What happens to a resource's data when the resource is deleted (decision D18).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "PascalCase")]
pub enum DeletionPolicy {
    /// Uninstall the releases; the catalog database, its PVC and the object store survive.
    #[default]
    Retain,
    /// Uninstall the releases and delete the data (catalog PVC, object store PVCs).
    Delete,
}

/// One long-running stream: a Kafka topic in, an Iceberg table out (decision D42).
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "StreamApp",
    namespaced,
    status = "StreamAppStatus",
    shortname = "sapp",
    doc = "A streaming app: a Kafka topic in, an Iceberg table out."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.source.topic.size() > 0 && self.source.topic.matches('^[A-Za-z0-9._-]{1,249}$')",
        "message": "a stream needs a topic of 1 to 249 characters: letters, digits, dot, underscore or dash"
    },
    {
        "rule": "self.sink.table.matches('^[a-z0-9_]+\\\\.[a-z0-9_]+$')",
        "message": "sink.table is schema.table, lower-case letters, digits and underscores"
    },
    {
        "rule": "self.sink.mode == 'merge' ? self.sink.mergeKeys.size() > 0 : !has(self.sink.mergeKeys) || self.sink.mergeKeys.size() == 0",
        "message": "sink.mode merge needs mergeKeys; append forbids them"
    }
]))]
pub struct StreamAppSpec {
    pub source: StreamSource,
    pub sink: StreamSink,
    #[serde(default)]
    pub engine: StreamEngine,
    /// The group whose members may see and stop the stream; absent means administrators only.
    #[serde(
        default,
        rename = "ownerGroup",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner_group: Option<String>,
    /// Groups that may READ the stream in Nova — list it and open it — and nothing else.
    /// Stopping it and changing it stay with `ownerGroup`. Absent means the owner group only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 16),
        inner(
            length(min = 1, max = 64),
            regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
        )
    )]
    pub viewers: Vec<String>,
    /// The `ServicePrincipal` the job runs as (convention: `pipeline-<ownerGroup>`).
    #[serde(default, rename = "runAs", skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 40), regex(pattern = r"^[a-z0-9][a-z0-9-]*$"))]
    pub run_as: Option<String>,
    #[serde(default, rename = "restartPolicy")]
    pub restart_policy: StreamRestartPolicy,
    /// What happens to this stream's source topic when the StreamApp is deleted (D18 applied
    /// to a stream). Defaults to Retain: the operator created the `KafkaTopic` without an
    /// owner reference, so the topic and every message stay. `Delete` lets Kubernetes delete
    /// the `KafkaTopic` with the stream, and Strimzi then deletes the topic.
    #[serde(default, rename = "deletionPolicy")]
    pub deletion_policy: DeletionPolicy,
    /// `true` stops the job and deletes its SparkApplication; the checkpoint is kept, so
    /// `stopped: false` resumes from it. The one verb Nova's page needs (D42).
    #[serde(default)]
    pub stopped: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum StreamEngine {
    /// Spark Structured Streaming through a `SparkApplication` (D42: the first engine).
    #[default]
    Spark,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum StreamFormat {
    #[default]
    Json,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StreamSource {
    /// Name of the `Connection` (`type: kafka`) whose `config.bootstrapServers` the job reads.
    /// Absent: the platform's own bus, `kafka-kafka-bootstrap.<namespace>.svc.cluster.local:9092`.
    #[serde(
        default,
        rename = "connectionRef",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub connection_ref: Option<String>,
    #[schemars(length(min = 1, max = 249), regex(pattern = r"^[A-Za-z0-9._-]+$"))]
    pub topic: String,
    #[serde(default)]
    pub format: StreamFormat,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
#[serde(rename_all = "lowercase")]
pub enum SinkMode {
    /// `foreachBatch` + `MERGE` on `mergeKeys`: the stream owns the key.
    #[default]
    Merge,
    /// Append-only: at-least-once.
    Append,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StreamSink {
    /// Catalog the sink table lives in; it must let `runAs` write.
    #[schemars(length(min = 1, max = 63), regex(pattern = r"^[a-z0-9][a-z0-9-]*$"))]
    pub catalog: String,
    /// `schema.table`.
    #[schemars(
        length(min = 3, max = 128),
        regex(pattern = r"^[a-z0-9_]+\.[a-z0-9_]+$")
    )]
    pub table: String,
    #[serde(default)]
    pub mode: SinkMode,
    /// Columns of `MERGE … ON`; 1 to 8, each one an existing column.
    #[serde(default, rename = "mergeKeys", skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(min = 0, max = 8),
        inner(length(min = 1, max = 63), regex(pattern = r"^[a-z0-9_]+$"))
    )]
    pub merge_keys: Vec<String>,
    /// S3 prefix for the checkpoint; absent means `checkpoints/<namespace>/<name>`.
    #[serde(
        default,
        rename = "checkpointPrefix",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(
        length(min = 1, max = 512),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_./-]*$")
    )]
    pub checkpoint_prefix: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum StreamRestartPolicy {
    #[default]
    Always,
    OnFailure,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct StreamAppStatus {
    /// `Pending`, `Running`, `Failed` or `Stopped`.
    #[serde(default)]
    pub phase: String,
    #[serde(default, rename = "lastError", skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// How many times Spark has submitted the application
    /// (`SparkApplication.status.executionAttempts`); absent until it exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempts: Option<i64>,
    /// When Spark last submitted the application (RFC 3339), from
    /// `SparkApplication.status.lastSubmissionAttemptTime`.
    #[serde(
        default,
        rename = "lastSubmittedAt",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_submitted_at: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

impl StreamAppSpec {
    /// The rules the schema enforces, repeated for the controller and the tests, plus the name.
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
                "stream name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        let topic_ok = !self.source.topic.is_empty()
            && self.source.topic.len() <= 249
            && self
                .source
                .topic
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !topic_ok {
            return Err("source.topic must be 1 to 249 characters: letters, digits, dot, underscore or dash".to_string());
        }
        if !catalog_ok(&self.sink.catalog) {
            return Err("sink.catalog must be a lower-case catalog name".to_string());
        }
        let mut parts = self.sink.table.split('.');
        let (schema, table) = (
            parts.next().unwrap_or_default(),
            parts.next().unwrap_or_default(),
        );
        if parts.next().is_some() || !data_identifier_ok(schema) || !data_identifier_ok(table) {
            return Err(
                "sink.table must be schema.table, lower-case letters, digits and underscores"
                    .to_string(),
            );
        }
        match self.sink.mode {
            SinkMode::Merge if self.sink.merge_keys.is_empty() => {
                return Err("sink.mode merge needs at least one merge key".to_string());
            }
            SinkMode::Append if !self.sink.merge_keys.is_empty() => {
                return Err("sink.mode append must not set mergeKeys".to_string());
            }
            _ => {}
        }
        if self.sink.merge_keys.len() > 8 {
            return Err("at most 8 merge keys".to_string());
        }
        for key in &self.sink.merge_keys {
            if !data_identifier_ok(key) {
                return Err(format!("merge key `{key}` must be a column name"));
            }
        }
        if self.viewers.len() > 16 {
            return Err("viewers holds at most 16 groups".to_string());
        }
        if let Some(bad) = self.viewers.iter().find(|group| !group_name_ok(group)) {
            return Err(format!("viewers holds `{bad}`, which is not a group name"));
        }
        Ok(())
    }
}

/// A lower-case column or schema identifier: a letter, then letters, digits, underscores or
/// dashes; at most 63 characters.
fn data_identifier_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

/// A catalog name: a lower-case letter or digit, then letters, digits or dashes; no underscore
/// (Lakekeeper and the `Catalog` resource spell it that way).
fn catalog_ok(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}
