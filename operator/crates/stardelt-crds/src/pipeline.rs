//! The `Pipeline` kind and its validation (#1628 slice 3): the task contract, the schedule and
//! trigger types, the run/status records and the rules `PipelineSpec::validate` enforces. The
//! definitions moved here byte for byte; the operator re-exports every name from `crd.rs`, so
//! `chart/crds/` and `schemas/` do not change.

use std::collections::BTreeMap;

use crate::agent_pod::{agent_image_ok, model_endpoint_ok};
use crate::condition::Condition;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// What a pipeline task does — the task contract behind `Pipeline`
/// (master spec §5, plugs 6, 7 and 12). `sql`, `notebook` (scheduled jobs
/// phases J0 and J1), `python` (a published `.py` file, #14), `dbt`, `quality`,
/// `spark-pipeline` run today; `agent` (#26), `delta-snapshot` (#81, slice 3) and `delta-copy`
/// (#81, slice 3b) declare their contracts here.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum TaskKind {
    /// SQL statement, run through the query engine as the run-as principal.
    Sql,
    /// Published Jupyter notebook, run with papermill as the run-as principal.
    /// The source is pinned by the object version in `config.objectVersion`.
    Notebook,
    /// Python transform: `config.file` is a published `.py` file pinned by
    /// `config.objectVersion`. It runs as the run-as principal in a pod of the
    /// notebook image (#14, #2711); `config.params` arrive as `PARAM_<NAME>`
    /// environment variables and through `stardelt.params()`.
    Python,
    /// dbt-core: `dbt build` of one selector (models and their tests) in the dbt tool image.
    Dbt,
    /// Data-quality gate: the SQL assertions in `checks` (a check passes when its
    /// query returns no rows). Runs as a task; dbt tests run inside a `dbt` task.
    Quality,
    /// A declared graph run by `spark-pipelines` on the owner group's `SparkCluster`: `dry-run`
    /// first, then `run` (#80). `project` is the bundle directory that holds
    /// `spark-pipeline.yml` and its sources.
    #[serde(rename = "spark-pipeline")]
    SparkPipeline,
    /// An agent task (#26): its contract is declared here (`PipelineTask.agent`); execution
    /// lands in a later slice.
    Agent,
    /// The zero-copy Delta Lake snapshot: `config.source`, `config.target` and
    /// `config.targetLocation` name the frozen source, the new Iceberg table and its separate
    /// empty location; a later slice runs it.
    #[serde(rename = "delta-snapshot")]
    DeltaSnapshot,
    /// The copy fallback for a Delta table the snapshot refuses (`#81` slice 3b): reads the Delta
    /// source with Delta Spark and writes a self-contained Iceberg table; `config.source`,
    /// `config.target` and `config.targetLocation`.
    #[serde(rename = "delta-copy")]
    DeltaCopy,
    /// Declarative file ingestion (`#4127`): reads new files from a `Volume` or an S3
    /// `Connection` into an Iceberg table according to the task's `ingestFiles` block.
    #[serde(rename = "ingest-files")]
    IngestFiles,
}

/// The file format an `ingest-files` task reads.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum IngestFormat {
    Csv,
    Json,
    Parquet,
}

/// How an `ingest-files` task writes rows into its target table.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IngestMode {
    /// Append new rows (the default).
    #[default]
    Append,
    /// Merge rows on `mergeKeys`.
    Merge,
}

/// What an `ingest-files` task does when new files carry columns the target table lacks.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub enum SchemaEvolution {
    /// Add the new columns to the target table (the default).
    #[default]
    AddColumns,
    /// Keep unmatched values in the rescue column rather than refusing the file.
    Rescue,
    /// Refuse the file when its schema differs.
    Fail,
}

/// Bounded schema for an `ingest-files` task's `formatOptions` map. Kubernetes' CEL cost
/// estimator refuses unbounded maps and strings, so the map and each value carry bounds.
fn ingest_format_options_schema(_: &mut schemars::generate::SchemaGenerator) -> schemars::Schema {
    serde_json::json!({
        "type": "object",
        "maxProperties": 16,
        "additionalProperties": {
            "type": "string",
            "maxLength": 256
        }
    })
    .try_into()
    .expect("the schema literal above is valid JSON Schema")
}

/// The `ingestFiles` block of a `kind: ingest-files` task (`#4127`): a source (one of a
/// `Volume` or an S3 `Connection`), an optional relative prefix and glob, the input format
/// and target table, merge and schema-evolution behaviour, optional quarantine and
/// checkpoint tables, and format options.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PipelineIngestFiles {
    /// Name of the `Volume` files are read from. Exactly one of `volume` and the task's
    /// `connection` is required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 40),
        regex(pattern = r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub volume: Option<String>,
    /// Relative key prefix inside the source; absent means the source root.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 512))]
    pub prefix: Option<String>,
    /// Relative glob inside the source, for example `events/*.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 512))]
    pub glob: Option<String>,
    /// Input file format: `csv`, `json` or `parquet`.
    pub format: IngestFormat,
    /// Destination Iceberg table as `catalog.schema.table`.
    #[schemars(
        length(min = 1, max = 400),
        regex(pattern = r"^[^\s.]+\.[^\s.]+\.[^\s.]+$")
    )]
    pub target: String,
    /// `append` (the default) or `merge`.
    #[serde(default)]
    pub mode: IngestMode,
    /// Columns that identify a row in `merge` mode; required there and refused otherwise.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 16), inner(length(min = 1, max = 128)))]
    pub merge_keys: Vec<String>,
    /// How new columns are handled: `addColumns` (the default), `rescue` or `fail`.
    #[serde(default)]
    pub schema_evolution: SchemaEvolution,
    /// Table that receives malformed rows, as `catalog.schema.table`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 400),
        regex(pattern = r"^[^\s.]+\.[^\s.]+\.[^\s.]+$")
    )]
    pub quarantine_table: Option<String>,
    /// Table that records the Iceberg checkpoint, as `catalog.schema.table`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 400),
        regex(pattern = r"^[^\s.]+\.[^\s.]+\.[^\s.]+$")
    )]
    pub checkpoint_table: Option<String>,
    /// Reader options for the input format; only the five allowed keys are accepted.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(schema_with = "ingest_format_options_schema")]
    pub format_options: BTreeMap<String, String>,
}

/// How a pipeline's writes reach the tables people read (WAP, nova#628).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PipelinePublish {
    /// Write straight to `main` (the default).
    #[default]
    Direct,
    /// Write to an `audit_<run>` branch, run the quality checks, then move `main` (nova#628).
    Wap,
    /// Write to an `audit_<run>` branch, run the quality checks, and stop before `main`:
    /// the branch waits for a person to decide (#123).
    Proposal,
}

/// One SQL assertion of a `quality` task: the check passes when the query returns no rows.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct QualityCheck {
    /// Unique within the task; the run page names the check by it.
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
    )]
    pub name: String,
    /// The assertion; it passes when it returns zero rows. `${table}` is the branch-qualified
    /// table during the audit (nova#628 decision 2).
    #[schemars(length(min = 1, max = 20000))]
    pub sql: String,
    /// `error` fails the run; `warn` records the rows and lets the run publish.
    #[serde(default)]
    pub severity: QualitySeverity,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum QualitySeverity {
    #[default]
    Error,
    Warn,
}

/// Schema for a task's `config` map. The bounds are not cosmetic: Kubernetes'
/// CEL cost estimator refuses unbounded maps and strings used by the `notebook`
/// rules at admission. 32 keys covers every kind's parameters, and 4096
/// characters is the `notebook` params limit the ticket sets.
fn task_config_schema(_: &mut schemars::generate::SchemaGenerator) -> schemars::Schema {
    serde_json::json!({
        "type": "object",
        "maxProperties": 32,
        "additionalProperties": {
            "type": "string",
            "maxLength": 4096
        }
    })
    .try_into()
    .expect("the schema literal above is valid JSON Schema")
}

/// How a `spark-pipeline` task refreshes its graph: `incremental` processes only what is new
/// (`spark-pipelines run`), `full` rebuilds every dataset (`--full-refresh-all`).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PipelineRefresh {
    #[default]
    Incremental,
    Full,
}

/// A tool an agent task may use (#26).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum AgentTool {
    /// Read the catalog.
    Catalog,
    /// Read SQL through the query engine.
    SqlRead,
    /// Explain a SQL statement.
    SqlExplain,
    /// Read a pipeline run's logs.
    PipelineLogs,
    /// Propose a change.
    Propose,
}

/// The hard ceilings of an agent task (#26). No defaults: an agent task always declares them.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PipelineAgentBudget {
    /// Most model tokens the task may use, 1 to 10000000.
    #[schemars(range(min = 1, max = 10000000))]
    pub max_model_tokens: i32,
    /// Most tool calls the task may make, 1 to 1000.
    #[schemars(range(min = 1, max = 1000))]
    pub max_tool_calls: i32,
    /// Longest the task may run, in minutes, 1 to 1440.
    #[schemars(range(min = 1, max = 1440))]
    pub max_minutes: i32,
}

/// The agent block of a `kind: agent` task (#26): goal, image, model, tools and budget.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.image == 'default' || self.image.matches('^ghcr[.]io/stardelt/agent(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}(@sha256:[0-9a-f]{64})?|@sha256:[0-9a-f]{64})$')",
        "message": "an agent image is `default` or ghcr.io/stardelt/agent, by tag, by digest, or both"
    },
    {
        "rule": "self.model == 'default' || self.model.matches('^[a-z0-9]([a-z0-9-]*[a-z0-9])?$')",
        "message": "an agent model is `default` or the name of a ModelEndpoint"
    },
    {
        "rule": "!has(self.tools) || self.tools.all(t, self.tools.exists_one(x, x == t))",
        "message": "an agent task names each tool once"
    }
]))]
pub struct PipelineAgent {
    /// What the agent is asked to do, 1 to 4000 characters.
    #[schemars(length(min = 1, max = 4000))]
    pub goal: String,
    /// `default` (the platform-built image) or `ghcr.io/stardelt/agent`, by tag, by digest or both.
    #[serde(default = "default_agent_image")]
    #[schemars(length(min = 1, max = 512))]
    pub image: String,
    /// `default` (the calling group's default `ModelEndpoint`) or a `ModelEndpoint` name.
    #[serde(default = "default_agent_model")]
    #[schemars(length(min = 1, max = 63))]
    pub model: String,
    /// The tools the agent may use; absent or empty means all five defaults.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 16))]
    pub tools: Vec<AgentTool>,
    /// The hard ceilings of the task.
    pub budget: PipelineAgentBudget,
}

fn default_agent_image() -> String {
    "default".to_string()
}

fn default_agent_model() -> String {
    "default".to_string()
}

/// One task of a `Pipeline`. A task starts when every task in `dependsOn` has succeeded.
///
/// A `notebook` task names its source in `config`: `notebook` is the `.ipynb`
/// file name and `objectVersion` the immutable published version; `params` is a
/// JSON object string that papermill passes to the notebook. A `python` task
/// names `config.file`, a published `.py` file, and its `objectVersion` the
/// same way. Nothing else is accepted, so a typo cannot silently become a
/// default.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": r"self.kind != 'python' || (has(self.config) && 'file' in self.config && self.config['file'].matches('^[A-Za-z0-9][A-Za-z0-9._ -]{0,127}\\.py$') && 'objectVersion' in self.config && self.config['objectVersion'].matches('^\\S{1,128}$'))",
        "message": "a python task needs config.file (a .py file name) and config.objectVersion (the published version)"
    },
    {
        "rule": r"self.kind != 'python' || !has(self.config) || self.config.all(k, k in ['file', 'objectVersion', 'params'])",
        "message": "python tasks accept only file, objectVersion and params"
    },
    {
        "rule": r"self.kind != 'python' || !has(self.config) || !('params' in self.config) || self.config['params'].size() <= 4096",
        "message": "python params must be a JSON object string of at most 4096 characters"
    },
    {
        "rule": r"self.kind != 'notebook' || (has(self.config) && 'notebook' in self.config && self.config['notebook'].matches('^[A-Za-z0-9][A-Za-z0-9._ -]{0,127}\\.ipynb$') && 'objectVersion' in self.config && self.config['objectVersion'].matches('^\\S{1,128}$'))",
        "message": "a notebook task needs config.notebook (a .ipynb file name) and config.objectVersion (the published version)"
    },
    {
        "rule": r"self.kind != 'notebook' || !has(self.config) || self.config.all(k, k in ['notebook', 'objectVersion', 'params'])",
        "message": "notebook tasks accept only notebook, objectVersion and params"
    },
    {
        "rule": r"self.kind != 'notebook' || !has(self.config) || !('params' in self.config) || self.config['params'].size() <= 4096",
        "message": "notebook params must be a JSON object string of at most 4096 characters"
    },
    {
        "rule": r"self.kind != 'delta-snapshot' || (has(self.config) && 'source' in self.config && 'target' in self.config && 'targetLocation' in self.config && self.config['source'].matches('^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/\\S{1,440}$') && self.config['targetLocation'].matches('^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/\\S{1,440}$') && self.config['target'].matches('^[^\\s.]+\\.[^\\s.]+\\.[^\\s.]+$'))",
        "message": "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
    },
    {
        "rule": r"self.kind != 'delta-snapshot' || !has(self.config) || self.config.all(k, k in ['source', 'target', 'targetLocation'])",
        "message": "a delta-snapshot task accepts only config.source, config.target and config.targetLocation"
    },
    {
        "rule": r"self.kind != 'delta-copy' || (has(self.config) && 'source' in self.config && 'target' in self.config && 'targetLocation' in self.config && self.config['source'].matches('^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/\\S{1,440}$') && self.config['targetLocation'].matches('^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/\\S{1,440}$') && self.config['target'].matches('^[^\\s.]+\\.[^\\s.]+\\.[^\\s.]+$'))",
        "message": "a delta-copy task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
    },
    {
        "rule": r"self.kind != 'delta-copy' || !has(self.config) || self.config.all(k, k in ['source', 'target', 'targetLocation'])",
        "message": "a delta-copy task accepts only config.source, config.target and config.targetLocation"
    },
    {
        "rule": r"self.kind != 'sql' || !has(self.connection)",
        "message": "a sql task cannot name a connection: it runs inside the engine"
    },
    {
        "rule": "!has(self.writes) || self.kind == 'sql' || self.kind == 'notebook' || self.kind == 'spark-pipeline'",
        "message": "only a sql, notebook or spark-pipeline task declares writes"
    },
    {
        "rule": "!has(self.writes) || self.writes.all(w, w.matches('^[^ .]+[.][^ .]+[.][^ .]+$'))",
        "message": "writes must be catalog.schema.table"
    },
    {
        "rule": "!has(self.checks) || self.kind == 'quality'",
        "message": "only a quality task declares checks"
    },
    {
        "rule": "self.kind != 'spark-pipeline' || (has(self.project) && size(self.project) > 0)",
        "message": "a spark-pipeline task needs project (the bundle directory with spark-pipeline.yml)"
    },
    {
        "rule": "self.kind == 'spark-pipeline' || !has(self.project)",
        "message": "only a spark-pipeline task names a project"
    },
    {
        "rule": "!has(self.files) || self.kind == 'spark-pipeline'",
        "message": "only a spark-pipeline task carries files"
    },
    {
        "rule": "self.kind != 'spark-pipeline' || !has(self.files) || ('spark-pipeline.yml' in self.files)",
        "message": "a spark-pipeline task's files must hold spark-pipeline.yml"
    },
    {
        "rule": "!has(self.refresh) || self.kind == 'spark-pipeline'",
        "message": "only a spark-pipeline task sets refresh"
    },
    {
        "rule": "!has(self.fullRefresh) || self.kind == 'spark-pipeline'",
        "message": "only a spark-pipeline task sets fullRefresh"
    },
    {
        "rule": "!has(self.refresh) || self.refresh != 'full' || !has(self.fullRefresh)",
        "message": "a spark-pipeline task sets refresh: full or fullRefresh, not both"
    },
    {
        "rule": "self.kind != 'agent' || has(self.agent)",
        "message": "an agent task needs an agent block"
    },
    {
        "rule": "self.kind == 'agent' || !has(self.agent)",
        "message": "only an agent task has an agent block"
    },
    {
        "rule": "self.kind != 'agent' || !has(self.connection)",
        "message": "an agent task cannot name a connection: its pod reaches only Nova"
    },
    {
        "rule": "self.kind != 'ingest-files' || has(self.ingestFiles)",
        "message": "an ingest-files task needs an ingestFiles block"
    },
    {
        "rule": "self.kind == 'ingest-files' || !has(self.ingestFiles)",
        "message": "only an ingest-files task has an ingestFiles block"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.config) || size(self.config) == 0",
        "message": "an ingest-files task cannot set config: its parameters belong in ingestFiles"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || has(self.ingestFiles.volume) != has(self.connection)",
        "message": "an ingest-files task needs exactly one of ingestFiles.volume and connection"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || self.ingestFiles.mode != 'merge' || (has(self.ingestFiles.mergeKeys) && size(self.ingestFiles.mergeKeys) > 0)",
        "message": "an ingest-files task in merge mode needs at least one mergeKeys entry"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || self.ingestFiles.mode == 'merge' || !has(self.ingestFiles.mergeKeys) || size(self.ingestFiles.mergeKeys) == 0",
        "message": "an ingest-files task names mergeKeys only in merge mode"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.mergeKeys) || self.ingestFiles.mergeKeys.all(k, self.ingestFiles.mergeKeys.exists_one(x, x == k))",
        "message": "ingest-files mergeKeys must name each column once"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.prefix) || (!self.ingestFiles.prefix.contains('..') && !self.ingestFiles.prefix.contains('//') && !self.ingestFiles.prefix.startsWith('/'))",
        "message": "ingest-files prefix must be a relative path without .., // or a leading /"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.glob) || (!self.ingestFiles.glob.contains('..') && !self.ingestFiles.glob.contains('//') && !self.ingestFiles.glob.startsWith('/'))",
        "message": "ingest-files glob must be a relative path without .., // or a leading /"
    },
    {
        "rule": "self.kind != 'ingest-files' || !has(self.ingestFiles) || ((!has(self.ingestFiles.quarantineTable) || self.ingestFiles.quarantineTable != self.ingestFiles.target) && (!has(self.ingestFiles.checkpointTable) || self.ingestFiles.checkpointTable != self.ingestFiles.target) && (!has(self.ingestFiles.quarantineTable) || !has(self.ingestFiles.checkpointTable) || self.ingestFiles.quarantineTable != self.ingestFiles.checkpointTable))",
        "message": "ingestFiles target, quarantineTable and checkpointTable must name different tables"
    }
]))]
pub struct PipelineTask {
    /// Unique within the pipeline; becomes the task id in the engine.
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
    )]
    pub name: String,
    pub kind: TaskKind,
    /// Names of the tasks that must succeed first.
    #[serde(default, rename = "dependsOn", skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 8))]
    pub depends_on: Vec<String>,
    /// The statement of a `sql` task. `${run.date}`, `${run.id}` and
    /// `${params.<name>}` are expanded when the task runs, not in the resource.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 100000))]
    pub sql: Option<String>,
    /// Warehouse that runs a `sql` task; absent means the default warehouse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub warehouse: Option<String>,
    /// The `Connection` whose secret fields this task receives as `CONN_<NAME>_<KEY>`: the name
    /// upper-cased with `-` written as `_`. The credentials reach the pod through `secretKeyRef`s
    /// and are never part of the resource, the DAG or a log. A `sql` task runs inside the engine
    /// and cannot name one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 40),
        regex(pattern = r"^[a-z]([a-z0-9-]*[a-z0-9])?$")
    )]
    pub connection: Option<String>,
    /// Task-specific parameters of the other kinds (model path, gate threshold, …).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(schema_with = "task_config_schema")]
    pub config: BTreeMap<String, String>,
    /// The tables a `sql`, `spark-pipeline` or `notebook` task writes, as `catalog.schema.table`.
    /// Only these get an audit branch when `spec.publish: wap`; a read leaves them alone (nova#628
    /// decision 3). A `sql` task's writes never make it a `wap` writer: only a `notebook` or
    /// `spark-pipeline` task writes the audit branch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 16), inner(length(min = 1, max = 512)))]
    pub writes: Vec<String>,
    /// A `quality` task's assertions; empty on every other kind.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 50))]
    pub checks: Vec<QualityCheck>,
    /// The declared graph a `spark-pipeline` task runs: a directory of the bundle that holds
    /// `spark-pipeline.yml` and its sources. Absent on every other kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 1, max = 128),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._/-]*$")
    )]
    pub project: Option<String>,
    /// The graph's files for a `spark-pipeline` task: relative path to text, `spark-pipeline.yml`
    /// and its sources. Empty on every other kind. The loader caps one file at 64 KiB and a whole
    /// graph at 256 KiB; the schema caps the count and each file's length.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    #[schemars(extend(
        "maxProperties" = 64,
        "additionalProperties" = { "type": "string", "maxLength": 65536 }
    ))]
    pub files: BTreeMap<String, String>,
    /// `incremental` (the default) or `full`; only a `spark-pipeline` task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub refresh: Option<PipelineRefresh>,
    /// Datasets to rebuild from scratch on every run; only a `spark-pipeline` task.
    #[serde(default, rename = "fullRefresh", skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 32), inner(length(min = 1, max = 128)))]
    pub full_refresh: Vec<String>,
    /// An `agent` task's agent block (#26): goal, image, model, tools and budget. Present only on
    /// a `kind: agent` task.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent: Option<PipelineAgent>,
    /// An `ingest-files` task's ingestion contract (`#4127`). Present only on a
    /// `kind: ingest-files` task.
    #[serde(
        default,
        rename = "ingestFiles",
        skip_serializing_if = "Option::is_none"
    )]
    pub ingest_files: Option<PipelineIngestFiles>,
}

/// Engine that orchestrates (and for `spark`, executes) the pipeline.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PipelineEngine {
    /// Default implementation Apache Airflow 3.
    #[default]
    Airflow,
    /// Apache Spark (Spark Connect) for heavy compute.
    Spark,
}

/// Whether a run waits for every named table or for any one of them.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PipelineTriggerMode {
    /// Start when every named table was updated.
    #[default]
    All,
    /// Start when any one named table was updated.
    Any,
}

/// What starts a run besides a person: the update of one or more tables.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct PipelineTrigger {
    /// Tables whose update starts the pipeline, as `catalog.schema.table`; 1 to 10.
    #[serde(rename = "tablesUpdated")]
    #[schemars(length(min = 1, max = 10), inner(length(min = 1, max = 512)))]
    pub tables_updated: Vec<String>,
    /// `all` (default) waits for every table, `any` for one of them.
    #[serde(default)]
    pub mode: PipelineTriggerMode,
}

/// When a pipeline runs by itself.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct PipelineSchedule {
    /// Five-field cron expression, for example `0 3 * * *`.
    #[schemars(length(min = 9, max = 100))]
    pub cron: String,
    /// IANA time zone name, for example `Europe/Berlin`. Absent means UTC.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
}

/// Who is told when a run of this pipeline ends. Each list holds at most five destination
/// names owned by the pipeline's `ownerGroup`; Nova refuses a name the group does not own
/// (`stardelt-nova#815`). The operator only carries them — it sends nothing.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct PipelineNotify {
    /// Destinations told when the run fails, after the last retry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 5), inner(length(min = 1, max = 64)))]
    pub on_failure: Vec<String>,
    /// Destinations told when the run succeeds.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 5), inner(length(min = 1, max = 64)))]
    pub on_success: Vec<String>,
    /// Destinations told on the first success after a failure.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 5), inner(length(min = 1, max = 64)))]
    pub on_recovered: Vec<String>,
}

/// Retry policy applied to every task.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct PipelineRetries {
    /// Extra attempts after the first failure.
    #[schemars(range(min = 0, max = 10))]
    pub attempts: i32,
    /// Wait between attempts, for example `5m`. Absent means one minute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backoff: Option<String>,
}

/// What happens when a run is due while the previous one is still running.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
pub enum PipelineConcurrency {
    /// Start the new run next to the old one.
    Allow,
    /// Skip the new run.
    #[default]
    Forbid,
    /// Stop the old run and start the new one.
    Replace,
}

/// A pipeline: tasks with dependencies, an optional schedule, run by one engine.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Pipeline",
    namespaced,
    status = "PipelineStatus",
    shortname = "pipe",
    doc = "A pipeline: tasks with dependencies and an optional schedule, run on one engine."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.tasks.all(t, self.tasks.exists_one(u, u.name == t.name))",
        "message": "task names must be unique"
    },
    {
        "rule": "self.tasks.all(t, !has(t.dependsOn) || t.dependsOn.all(d, d != t.name && self.tasks.exists(u, u.name == d)))",
        "message": "dependsOn must name other tasks of this pipeline"
    },
    {
        "rule": "self.tasks.all(t, t.kind != 'sql' || has(t.sql))",
        "message": "a sql task needs a sql statement"
    },
    {
        "rule": "!has(self.publish) || !(self.publish in ['wap', 'proposal']) || self.tasks.exists(t, t.kind == 'quality' && has(t.checks) && size(t.checks) > 0)",
        "message": "publish: wap needs a quality task with at least one check"
    },
    {
        "rule": "!has(self.publish) || !(self.publish in ['wap', 'proposal']) || self.tasks.exists(t, (t.kind == 'notebook' || t.kind == 'spark-pipeline') && has(t.writes) && size(t.writes) > 0)",
        "message": "publish: wap needs a task that writes at least one table"
    },
    {
        "rule": "!has(self.publish) || !(self.publish in ['wap', 'proposal']) || self.tasks.all(t, t.kind != 'sql' || !has(t.writes) || size(t.writes) == 0)",
        "message": "publish: wap moves main from the audit branch, so a sql task cannot declare writes: only a notebook or spark-pipeline task writes under wap"
    },
    {
        "rule": "!has(self.notify) || has(self.ownerGroup)",
        "message": "notify needs an ownerGroup: only a pipeline's owner group can name destinations"
    },
    {
        "rule": "!has(self.schedule) || !has(self.triggers)",
        "message": "a pipeline has spec.schedule or spec.triggers, not both"
    }
]))]
pub struct PipelineSpec {
    /// Tasks of the pipeline; at least one, at most 30.
    #[schemars(length(min = 1, max = 30))]
    pub tasks: Vec<PipelineTask>,
    /// Optional schedule; a pipeline without one runs on demand only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule: Option<PipelineSchedule>,
    /// Tables whose update starts a run. At most one trigger today, and not together with
    /// `spec.schedule`; absent means the pipeline starts on demand or by its cron only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 1))]
    pub triggers: Vec<PipelineTrigger>,
    /// The group that owns the pipeline: its members see it, run it and pause it in Nova. Optional so
    /// that existing pipelines keep working; a pipeline without an owner is visible to administrators only.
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
    /// One sentence a person reads on the Pipelines page: what this pipeline does. Optional;
    /// absent keeps every existing pipeline valid and renders as no line.
    #[serde(
        default,
        rename = "description",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(max = 200))]
    pub description: Option<String>,
    /// Service principal the tasks run as. Absent means the platform's default pipeline principal.
    /// By convention the principal of the owner group, named `pipeline-<ownerGroup>`; Nova's Schedule
    /// writes that name.
    #[serde(default, rename = "runAs", skip_serializing_if = "Option::is_none")]
    pub run_as: Option<String>,
    /// Groups that may READ the pipeline in Nova — list it, open it, see its runs — and
    /// nothing else. Running, pausing, resuming and deleting stay with `ownerGroup`.
    /// Absent means the owner group only, which is what every pipeline had before this field.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 16),
        inner(
            length(min = 1, max = 64),
            regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
        )
    )]
    pub viewers: Vec<String>,
    /// Values for `${params.<name>}` in task statements.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub params: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<PipelineRetries>,
    /// Longest a whole run may take, for example `2h`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<String>,
    #[serde(default)]
    pub concurrency: PipelineConcurrency,
    #[serde(default)]
    pub engine: PipelineEngine,
    /// `direct` (default), `wap` or `proposal`; `wap` and `proposal` need a `quality` task with
    /// at least one check and a `notebook` or `spark-pipeline` task that writes. `proposal`
    /// stops after the checks and keeps its audit branch for a person to decide (#123).
    #[serde(default)]
    pub publish: PipelinePublish,
    /// Who to tell when a run ends; names of destinations owned by `ownerGroup`. Optional:
    /// a pipeline without it notifies nobody.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<PipelineNotify>,
}

/// The `config` keys a `notebook` task accepts. The CEL rule spells the same list.
const NOTEBOOK_CONFIG_KEYS: [&str; 3] = ["notebook", "objectVersion", "params"];

/// Most parameters one notebook task may pass to papermill.
const MAX_NOTEBOOK_PARAMS: usize = 32;

/// The `config` keys a python task accepts.
const PYTHON_CONFIG_KEYS: [&str; 3] = ["file", "objectVersion", "params"];

/// Most characters of a python task's `params` JSON object string.
const MAX_PYTHON_PARAMS_CHARS: usize = 4096;

pub(crate) const DELTA_SNAPSHOT_NEEDS_CONFIG: &str = "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)";
pub(crate) const DELTA_SNAPSHOT_ONLY_KEYS: &str =
    "a delta-snapshot task accepts only config.source, config.target and config.targetLocation";
pub(crate) const DELTA_SNAPSHOT_BAD_LOCATION: &str = "delta-snapshot config.source and config.targetLocation must be s3://<bucket>/<prefix> locations";
pub(crate) const DELTA_SNAPSHOT_BAD_TARGET: &str =
    "delta-snapshot config.target must be <catalog>.<namespace>.<table>";
pub(crate) const DELTA_SNAPSHOT_SHARED_LOCATION: &str = "delta-snapshot config.targetLocation must be a separate empty location, not the source, inside it or above it";

/// `s3://<bucket>/<prefix>`: bucket 3 to 63 chars `[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]`,
/// then `/` and a non-empty prefix of at most 440 chars with no whitespace or control char.
fn s3_location_ok(location: &str) -> bool {
    if location.chars().count() > 512 {
        return false;
    }
    let Some(rest) = location.strip_prefix("s3://") else {
        return false;
    };
    let Some((bucket, prefix)) = rest.split_once('/') else {
        return false;
    };
    let bucket = bucket.as_bytes();
    let first = bucket.first();
    let last = bucket.last();
    if !(3..=63).contains(&bucket.len())
        || !first.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        || !last.is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        || !bucket
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'-'))
    {
        return false;
    }
    let prefix_len = prefix.chars().count();
    (1..=440).contains(&prefix_len) && !prefix.chars().any(|c| c.is_whitespace() || c.is_control())
}

/// `<catalog>.<namespace>.<table>`: three non-empty parts, no part with whitespace, a dot
/// or a control character; total at most 400 chars.
fn snapshot_target_ok(target: &str) -> bool {
    target.chars().count() <= 400
        && target.split('.').count() == 3
        && target.split('.').all(|part| {
            !part.is_empty()
                && !part
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || c == '.')
        })
}

/// Whether two s3 locations are the same, one inside the other, or one above the other:
/// compare after stripping one trailing `/`, and a prefix counts only at a `/` boundary.
fn s3_locations_overlap(a: &str, b: &str) -> bool {
    fn nested(above: &str, below: &str) -> bool {
        below
            .strip_prefix(above)
            .is_some_and(|rest| rest.starts_with('/'))
    }
    let a = a.strip_suffix('/').unwrap_or(a);
    let b = b.strip_suffix('/').unwrap_or(b);
    a == b || nested(a, b) || nested(b, a)
}

/// The `delta-snapshot` and `delta-copy` rules of [`PipelineSpec::validate`], with the same
/// sentences as the CEL messages, keyed by the kind word.
fn delta_task_config(word: &str, config: Option<&BTreeMap<String, String>>) -> Result<(), String> {
    let (needs_config, only_keys, bad_location, bad_target, shared_location) = if word
        == "delta-snapshot"
    {
        (
            DELTA_SNAPSHOT_NEEDS_CONFIG.to_string(),
            DELTA_SNAPSHOT_ONLY_KEYS.to_string(),
            DELTA_SNAPSHOT_BAD_LOCATION.to_string(),
            DELTA_SNAPSHOT_BAD_TARGET.to_string(),
            DELTA_SNAPSHOT_SHARED_LOCATION.to_string(),
        )
    } else {
        (
            format!(
                "a {word} task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
            ),
            format!(
                "a {word} task accepts only config.source, config.target and config.targetLocation"
            ),
            format!(
                "{word} config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
            ),
            format!("{word} config.target must be <catalog>.<namespace>.<table>"),
            format!(
                "{word} config.targetLocation must be a separate empty location, not the source, inside it or above it"
            ),
        )
    };
    let config = config.ok_or_else(|| needs_config.clone())?;
    if !["source", "target", "targetLocation"]
        .iter()
        .all(|key| config.contains_key(*key))
    {
        return Err(needs_config);
    }
    if config
        .keys()
        .any(|key| !matches!(key.as_str(), "source" | "target" | "targetLocation"))
    {
        return Err(only_keys);
    }
    let source = config.get("source").expect("checked above");
    let target = config.get("target").expect("checked above");
    let target_location = config.get("targetLocation").expect("checked above");
    if !s3_location_ok(source) {
        return Err(bad_location);
    }
    if !snapshot_target_ok(target) {
        return Err(bad_target);
    }
    if !s3_location_ok(target_location) {
        return Err(bad_location);
    }
    if s3_locations_overlap(source, target_location) {
        return Err(shared_location);
    }
    Ok(())
}

/// The `formatOptions` keys an `ingest-files` task accepts.
const INGEST_FORMAT_OPTION_KEYS: [&str; 5] = [
    "delimiter",
    "header",
    "encoding",
    "multiline",
    "compression",
];

/// Most characters one `ingest-files` `formatOptions` value may hold.
const MAX_INGEST_FORMAT_OPTION_CHARS: usize = 256;

fn ingest_volume_ok(volume: &str) -> bool {
    volume.len() <= 40
        && volume
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_lowercase)
        && volume
            .as_bytes()
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && volume
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn inspect_path(value: &str) -> Result<(), &'static str> {
    if value.is_empty()
        || value.chars().count() > 512
        || value.contains("..")
        || value.contains("//")
        || value.starts_with('/')
    {
        return Err("relative");
    }
    if value.contains('\\') || value.chars().any(char::is_control) {
        return Err("characters");
    }
    Ok(())
}

fn ingest_table_ok(table: &str) -> bool {
    table.chars().count() <= 400
        && table.split('.').count() == 3
        && table.split('.').all(|part| {
            !part.is_empty()
                && !part
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || c == '\\')
        })
}

/// The `ingest-files` rules of [`PipelineSpec::validate`], with the same sentences as the CEL
/// messages plus the shape and character rules the schema cannot express (`#4127`).
fn validate_ingest_files_task(task: &PipelineTask) -> Result<(), String> {
    if task.kind == TaskKind::IngestFiles {
        if task.ingest_files.is_none() {
            return Err("an ingest-files task needs an ingestFiles block".to_string());
        }
    } else if task.ingest_files.is_some() {
        return Err("only an ingest-files task has an ingestFiles block".to_string());
    }
    let Some(ingest) = &task.ingest_files else {
        return Ok(());
    };
    if !task.config.is_empty() {
        return Err(
            "an ingest-files task cannot set config: its parameters belong in ingestFiles"
                .to_string(),
        );
    }
    if ingest.volume.is_some() == task.connection.is_some() {
        return Err(
            "an ingest-files task needs exactly one of ingestFiles.volume and connection"
                .to_string(),
        );
    }
    if let Some(volume) = &ingest.volume
        && !ingest_volume_ok(volume)
    {
        return Err(
            "ingestFiles.volume must be a volume name (1 to 40 lower-case letters, digits and dashes, starting with a letter)"
                .to_string(),
        );
    }
    if ingest.mode == IngestMode::Merge && ingest.merge_keys.is_empty() {
        return Err(
            "an ingest-files task in merge mode needs at least one mergeKeys entry".to_string(),
        );
    }
    if ingest.mode != IngestMode::Merge && !ingest.merge_keys.is_empty() {
        return Err("an ingest-files task names mergeKeys only in merge mode".to_string());
    }
    if ingest.merge_keys.len() > 16 {
        return Err("ingest-files mergeKeys names at most 16 columns".to_string());
    }
    if ingest.merge_keys.iter().any(|key| {
        key.is_empty()
            || key.chars().count() > 128
            || key.contains('\\')
            || key.chars().any(char::is_control)
    }) {
        return Err("ingest-files mergeKeys must name non-empty columns".to_string());
    }
    let mut keys = std::collections::BTreeSet::new();
    for key in &ingest.merge_keys {
        if !keys.insert(key.as_str()) {
            return Err("ingest-files mergeKeys must name each column once".to_string());
        }
    }
    for (word, value) in [("prefix", &ingest.prefix), ("glob", &ingest.glob)] {
        if let Some(value) = value {
            match inspect_path(value) {
                Ok(()) => {}
                Err("relative") => {
                    return Err(format!(
                        "ingest-files {word} must be a relative path without .., // or a leading /"
                    ));
                }
                Err(_) => {
                    return Err(format!(
                        "ingest-files {word} must not contain backslash or control characters"
                    ));
                }
            }
        }
    }
    if ingest.format_options.len() > 16 {
        return Err("ingestFiles.formatOptions names at most 16 options".to_string());
    }
    if let Some(key) = ingest
        .format_options
        .keys()
        .find(|key| !INGEST_FORMAT_OPTION_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "ingestFiles.formatOptions accepts only delimiter, header, encoding, multiline and compression (found `{key}`)"
        ));
    }
    for value in ingest.format_options.values() {
        if value.chars().count() > MAX_INGEST_FORMAT_OPTION_CHARS {
            return Err("ingestFiles.formatOptions values are at most 256 characters".to_string());
        }
        if value.contains('\\') || value.chars().any(char::is_control) {
            return Err(
                "ingestFiles.formatOptions values must not contain backslash or control characters"
                    .to_string(),
            );
        }
    }
    if !ingest_table_ok(&ingest.target) {
        return Err("ingestFiles.target must be catalog.schema.table".to_string());
    }
    for (name, table) in [
        ("quarantineTable", &ingest.quarantine_table),
        ("checkpointTable", &ingest.checkpoint_table),
    ] {
        if let Some(table) = table
            && !ingest_table_ok(table)
        {
            return Err(format!("ingestFiles.{name} must be catalog.schema.table"));
        }
    }
    let quarantine = ingest.quarantine_table.as_deref();
    let checkpoint = ingest.checkpoint_table.as_deref();
    if quarantine == Some(ingest.target.as_str())
        || checkpoint == Some(ingest.target.as_str())
        || (quarantine.is_some() && quarantine == checkpoint)
    {
        return Err(
            "ingestFiles target, quarantineTable and checkpointTable must name different tables"
                .to_string(),
        );
    }
    Ok(())
}

/// A notebook file name: 1 to 128 characters from `[A-Za-z0-9._ -]`, starting
/// with a letter or digit and ending in `.ipynb`. The task's CEL rule spells the
/// same regular expression for admission.
fn notebook_file_ok(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".ipynb") else {
        return false;
    };
    let bytes = stem.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b' ' | b'-'))
}

/// A python file name: 1 to 128 characters from `[A-Za-z0-9._ -]`, starting
/// with a letter or digit and ending in `.py`. The task's CEL rule spells the
/// same regular expression for admission.
fn python_file_ok(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".py") else {
        return false;
    };
    let bytes = stem.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b' ' | b'-'))
}

/// A published object version: 1 to 128 characters, none of them whitespace.
fn object_version_ok(version: &str) -> bool {
    let count = version.chars().count();
    (1..=128).contains(&count) && !version.chars().any(char::is_whitespace)
}

/// The `notebook` rules of [`PipelineSpec::validate`], with the same sentences as
/// the CEL messages (spike #268: a notebook is pinned by an immutable object
/// version, never by a branch or tag).
fn validate_notebook_task(task: &PipelineTask) -> Result<(), String> {
    let needs = "a notebook task needs config.notebook (a .ipynb file name) and config.objectVersion (the published version)";
    let file_ok = task
        .config
        .get("notebook")
        .is_some_and(|name| notebook_file_ok(name));
    let version_ok = task
        .config
        .get("objectVersion")
        .is_some_and(|version| object_version_ok(version));
    if !file_ok || !version_ok {
        return Err(needs.to_string());
    }
    if let Some(key) = task
        .config
        .keys()
        .find(|key| !NOTEBOOK_CONFIG_KEYS.contains(&key.as_str()))
    {
        return Err(format!(
            "notebook tasks accept only notebook, objectVersion and params (found `{key}`)"
        ));
    }
    if let Some(params) = task.config.get("params") {
        let invalid =
            "notebook params must be a JSON object string of string values, at most 32 keys";
        let parsed: BTreeMap<String, String> =
            serde_json::from_str(params).map_err(|_| invalid.to_string())?;
        if parsed.len() > MAX_NOTEBOOK_PARAMS {
            return Err(invalid.to_string());
        }
    }
    Ok(())
}

/// The `python` rules of [`PipelineSpec::validate`], with the same sentences as
/// the CEL messages: `config.file` is a published `.py` file pinned by an
/// immutable `config.objectVersion`, and nothing else is accepted (#14).
fn validate_python_task(task: &PipelineTask) -> Result<(), String> {
    let needs = "a python task needs config.file (a .py file name) and config.objectVersion (the published version)";
    let file_ok = task
        .config
        .get("file")
        .is_some_and(|name| python_file_ok(name));
    let version_ok = task
        .config
        .get("objectVersion")
        .is_some_and(|version| object_version_ok(version));
    if !file_ok || !version_ok {
        return Err(needs.to_string());
    }
    if task
        .config
        .keys()
        .any(|key| !PYTHON_CONFIG_KEYS.contains(&key.as_str()))
    {
        return Err("python tasks accept only file, objectVersion and params".to_string());
    }
    if task
        .config
        .get("params")
        .is_some_and(|params| params.chars().count() > MAX_PYTHON_PARAMS_CHARS)
    {
        return Err(
            "python params must be a JSON object string of at most 4096 characters".to_string(),
        );
    }
    Ok(())
}

/// The `agent` rules of [`PipelineSpec::validate`], with the same sentences as the CEL
/// messages (#26): the task kind's block, the goal, image, model, tools and budget.
fn validate_agent_task(task: &PipelineTask) -> Result<(), String> {
    if task.kind == TaskKind::Agent {
        if task.agent.is_none() {
            return Err("an agent task needs an agent block".to_string());
        }
    } else if task.agent.is_some() {
        return Err("only an agent task has an agent block".to_string());
    }
    let Some(agent) = &task.agent else {
        return Ok(());
    };
    if task.connection.is_some() {
        return Err(
            "an agent task cannot name a connection: its pod reaches only Nova".to_string(),
        );
    }
    let goal_len = agent.goal.chars().count();
    if !(1..=4000).contains(&goal_len) {
        return Err("an agent goal is 1 to 4000 characters".to_string());
    }
    if agent.image != "default" && !agent_image_ok(&agent.image) {
        return Err(
            "an agent image is `default` or ghcr.io/stardelt/agent, by tag, by digest, or both"
                .to_string(),
        );
    }
    if agent.model != "default" && !model_endpoint_ok(&agent.model) {
        return Err("an agent model is `default` or the name of a ModelEndpoint".to_string());
    }
    if agent.tools.len() > 16 {
        return Err("an agent task names at most 16 tools".to_string());
    }
    for (index, tool) in agent.tools.iter().enumerate() {
        if agent.tools[..index].contains(tool) {
            return Err("an agent task names each tool once".to_string());
        }
    }
    if !(1..=10000000).contains(&agent.budget.max_model_tokens) {
        return Err("an agent budget's maxModelTokens is 1 to 10000000".to_string());
    }
    if !(1..=1000).contains(&agent.budget.max_tool_calls) {
        return Err("an agent budget's maxToolCalls is 1 to 1000".to_string());
    }
    if !(1..=1440).contains(&agent.budget.max_minutes) {
        return Err("an agent budget's maxMinutes is 1 to 1440".to_string());
    }
    Ok(())
}

impl PipelineSpec {
    /// The rules the schema's CEL validations also enforce, plus the one they cannot
    /// express (no dependency cycles), in one place for the controller and the tests.
    pub fn validate(&self) -> Result<(), String> {
        if let Some(group) = &self.owner_group
            && !group_name_ok(group)
        {
            return Err("ownerGroup must be a valid group name".to_string());
        }
        if self.schedule.is_some() && !self.triggers.is_empty() {
            return Err("a pipeline has spec.schedule or spec.triggers, not both".to_string());
        }
        if self.triggers.len() > 1 {
            return Err("a pipeline has one trigger today".to_string());
        }
        let written: std::collections::BTreeSet<&str> = self
            .tasks
            .iter()
            .flat_map(|task| task.writes.iter().map(String::as_str))
            .collect();
        for trigger in &self.triggers {
            if trigger.tables_updated.is_empty() {
                return Err("a trigger needs at least one table in tablesUpdated".to_string());
            }
            for table in &trigger.tables_updated {
                let parts: Vec<&str> = table.split('.').collect();
                if parts.len() != 3
                    || parts
                        .iter()
                        .any(|p| p.is_empty() || p.contains(char::is_whitespace))
                {
                    return Err(format!(
                        "trigger table `{table}` is not catalog.schema.table"
                    ));
                }
                if written.contains(table.as_str()) {
                    return Err(format!(
                        "trigger table `{table}` is written by this pipeline: a pipeline cannot be triggered by its own output"
                    ));
                }
            }
        }
        let mut names = std::collections::BTreeSet::new();
        for task in &self.tasks {
            if !names.insert(task.name.as_str()) {
                return Err(format!("task name `{}` is used twice", task.name));
            }
            if task.kind == TaskKind::Sql && task.sql.is_none() {
                return Err(format!("sql task `{}` needs a sql statement", task.name));
            }
            if task.kind == TaskKind::Notebook {
                validate_notebook_task(task)?;
            }
            if task.kind == TaskKind::Python {
                validate_python_task(task)?;
            }
            if task.kind == TaskKind::DeltaSnapshot {
                delta_task_config("delta-snapshot", Some(&task.config))?;
            }
            if task.kind == TaskKind::DeltaCopy {
                delta_task_config("delta-copy", Some(&task.config))?;
            }
            validate_agent_task(task)?;
            validate_ingest_files_task(task)?;
            if let Some(connection) = &task.connection {
                if !connection_name_ok(connection) {
                    return Err(format!(
                        "task `{}` names `{connection}`, which is not a connection name (1 to 40 lower-case letters, digits and dashes, starting with a letter)",
                        task.name
                    ));
                }
                if task.kind == TaskKind::Sql {
                    return Err(format!(
                        "task `{}` is a sql task: a connection is used by a task that runs in a pod (notebook, python or dbt)",
                        task.name
                    ));
                }
            }
            if !task.writes.is_empty()
                && !matches!(
                    task.kind,
                    TaskKind::SparkPipeline | TaskKind::Notebook | TaskKind::Sql
                )
            {
                return Err(format!(
                    "task `{}` cannot write a table: only a sql, notebook or spark-pipeline task declares writes",
                    task.name
                ));
            }
            for table in &task.writes {
                let parts: Vec<&str> = table.split('.').collect();
                if parts.len() != 3
                    || parts
                        .iter()
                        .any(|p| p.is_empty() || p.contains(char::is_whitespace))
                {
                    return Err(format!(
                        "task `{}` writes `{table}`, which is not catalog.schema.table",
                        task.name
                    ));
                }
            }
            if !task.checks.is_empty() && task.kind != TaskKind::Quality {
                return Err(format!(
                    "task `{}` is not a quality task: only a quality task declares checks",
                    task.name
                ));
            }
            if task.kind == TaskKind::SparkPipeline
                && task.project.as_deref().is_none_or(str::is_empty)
            {
                return Err(format!(
                    "spark-pipeline task `{}` needs project (the bundle directory with spark-pipeline.yml)",
                    task.name
                ));
            }
            if task.kind != TaskKind::SparkPipeline && task.project.is_some() {
                return Err(format!(
                    "task `{}` is not a spark-pipeline task: only a spark-pipeline task names a project",
                    task.name
                ));
            }
            if task.refresh.is_some() && task.kind != TaskKind::SparkPipeline {
                return Err(format!(
                    "task `{}` is not a spark-pipeline task: only a spark-pipeline task sets refresh",
                    task.name
                ));
            }
            if !task.full_refresh.is_empty() && task.kind != TaskKind::SparkPipeline {
                return Err(format!(
                    "task `{}` is not a spark-pipeline task: only a spark-pipeline task sets fullRefresh",
                    task.name
                ));
            }
            if task.kind == TaskKind::SparkPipeline
                && task.refresh == Some(PipelineRefresh::Full)
                && !task.full_refresh.is_empty()
            {
                return Err(format!(
                    "spark-pipeline task `{}` sets refresh: full and fullRefresh: give one of them",
                    task.name
                ));
            }
        }
        for task in &self.tasks {
            for dep in &task.depends_on {
                if dep == &task.name || !names.contains(dep.as_str()) {
                    return Err(format!(
                        "task `{}` depends on `{dep}`, which is not another task of this pipeline",
                        task.name
                    ));
                }
            }
        }
        if matches!(
            self.publish,
            PipelinePublish::Wap | PipelinePublish::Proposal
        ) && !self
            .tasks
            .iter()
            .any(|t| t.kind == TaskKind::Quality && !t.checks.is_empty())
        {
            return Err("publish: wap needs a quality task with at least one check".to_string());
        }
        if matches!(
            self.publish,
            PipelinePublish::Wap | PipelinePublish::Proposal
        ) && !self.tasks.iter().any(|t| {
            matches!(t.kind, TaskKind::Notebook | TaskKind::SparkPipeline) && !t.writes.is_empty()
        }) {
            return Err("publish: wap needs a task that writes at least one table".to_string());
        }
        if matches!(
            self.publish,
            PipelinePublish::Wap | PipelinePublish::Proposal
        ) && self
            .tasks
            .iter()
            .any(|t| t.kind == TaskKind::Sql && !t.writes.is_empty())
        {
            return Err(
                "publish: wap moves main from the audit branch, so a sql task cannot declare writes: \
                 only a notebook or spark-pipeline task writes under wap"
                    .to_string(),
            );
        }
        if let Some(notify) = &self.notify {
            if self.owner_group.is_none() {
                return Err(
                    "notify needs an ownerGroup: only a pipeline's owner group can name destinations"
                        .to_string(),
                );
            }
            for (list, names) in [
                ("onFailure", &notify.on_failure),
                ("onSuccess", &notify.on_success),
                ("onRecovered", &notify.on_recovered),
            ] {
                if names.len() > 5 {
                    return Err(format!("notify.{list} names at most 5 destinations"));
                }
                let mut seen = std::collections::BTreeSet::new();
                for name in names {
                    if name.trim().is_empty() || name.chars().count() > 64 {
                        return Err(format!(
                            "notify.{list} holds `{name}`, which is not a destination name (1 to 64 characters)"
                        ));
                    }
                    if name != name.trim() {
                        return Err(format!(
                            "notify.{list} holds `{name}`, which has leading or trailing whitespace"
                        ));
                    }
                    if !seen.insert(name.as_str()) {
                        return Err(format!("notify.{list} names `{name}` twice"));
                    }
                }
            }
        }
        // Kahn's algorithm: whatever cannot be ordered lies on or behind a cycle.
        let mut waiting: std::collections::BTreeMap<&str, usize> = self
            .tasks
            .iter()
            .map(|t| (t.name.as_str(), t.depends_on.len()))
            .collect();
        let mut ready: Vec<&str> = waiting
            .iter()
            .filter(|(_, n)| **n == 0)
            .map(|(name, _)| *name)
            .collect();
        let mut done = 0;
        while let Some(name) = ready.pop() {
            done += 1;
            for task in self
                .tasks
                .iter()
                .filter(|t| t.depends_on.iter().any(|d| d == name))
            {
                let n = waiting.get_mut(task.name.as_str()).expect("known task");
                *n -= 1;
                if *n == 0 {
                    ready.push(task.name.as_str());
                }
            }
        }
        if done != self.tasks.len() {
            return Err("the tasks depend on each other in a circle".to_string());
        }
        Ok(())
    }
}

/// Last-known run of a pipeline. Intentionally minimal: the authoritative history
/// belongs to the engine adapter (Airflow / Spark); this is the operator's view.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema)]
pub struct PipelineRun {
    pub id: String,
    /// Free-form until the adapters land (`queued` | `running` | `succeeded` | `failed`).
    pub state: String,
    #[serde(default, rename = "startedAt", skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct PipelineStatus {
    #[serde(default)]
    pub phase: String,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
    #[serde(default)]
    pub runs: Vec<PipelineRun>,
}

/// A group name as Keycloak and the platform's resources spell it: 1 to 64 characters, starting
/// with a letter or digit, then letters, digits, dot, underscore or dash.
pub fn group_name_ok(group: &str) -> bool {
    let bytes = group.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// The name rule of a `Connection` (1-40 lower-case letters, digits and dashes, starting with a
/// letter and not ending in a dash). `ConnectionSpec::validate` and a `PipelineTask.connection`
/// share it, so a pipeline can never name a connection the API would refuse to create.
pub fn connection_name_ok(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 40
        && name.as_bytes()[0].is_ascii_lowercase()
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
            .collect()
    }

    #[test]
    fn a_delta_copy_task_uses_its_own_sentences() {
        let valid = config(&[
            ("source", "s3://lake/delta/events"),
            ("target", "warehouse.gold.events_copy"),
            ("targetLocation", "s3://lake/iceberg/events_copy"),
        ]);
        assert_eq!(delta_task_config("delta-copy", Some(&valid)), Ok(()));
        assert_eq!(
            delta_task_config("delta-copy", Some(&config(&[("source", "s3://lake/delta/events")]))),
            Err("a delta-copy task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)".to_string())
        );
        let mut extra = valid.clone();
        extra.insert("extra".to_string(), "x".to_string());
        assert_eq!(
            delta_task_config("delta-copy", Some(&extra)),
            Err("a delta-copy task accepts only config.source, config.target and config.targetLocation".to_string())
        );
        let bad_location = config(&[
            ("source", "http://169.254.169.254/x"),
            ("target", "warehouse.gold.events_copy"),
            ("targetLocation", "s3://lake/iceberg/events_copy"),
        ]);
        assert_eq!(
            delta_task_config("delta-copy", Some(&bad_location)),
            Err("delta-copy config.source and config.targetLocation must be s3://<bucket>/<prefix> locations".to_string())
        );
        let bad_target = config(&[
            ("source", "s3://lake/delta/events"),
            ("target", "gold.events_copy"),
            ("targetLocation", "s3://lake/iceberg/events_copy"),
        ]);
        assert_eq!(
            delta_task_config("delta-copy", Some(&bad_target)),
            Err("delta-copy config.target must be <catalog>.<namespace>.<table>".to_string())
        );
        for location in [
            "s3://lake/delta/events",
            "s3://lake/delta/events/iceberg",
            "s3://lake/delta",
        ] {
            let shared = config(&[
                ("source", "s3://lake/delta/events"),
                ("target", "warehouse.gold.events_copy"),
                ("targetLocation", location),
            ]);
            assert_eq!(
                delta_task_config("delta-copy", Some(&shared)),
                Err("delta-copy config.targetLocation must be a separate empty location, not the source, inside it or above it".to_string())
            );
        }
    }

    #[test]
    fn a_delta_snapshot_task_keeps_its_sentences() {
        let valid = config(&[
            ("source", "s3://lake/delta/events"),
            ("target", "warehouse.gold.events"),
            ("targetLocation", "s3://lake/iceberg/events"),
        ]);
        assert_eq!(delta_task_config("delta-snapshot", Some(&valid)), Ok(()));
        assert_eq!(
            delta_task_config(
                "delta-snapshot",
                Some(&config(&[("source", "s3://lake/delta/events")]))
            ),
            Err(DELTA_SNAPSHOT_NEEDS_CONFIG.to_string())
        );
        let bad_location = config(&[
            ("source", "http://169.254.169.254/x"),
            ("target", "warehouse.gold.events"),
            ("targetLocation", "s3://lake/iceberg/events"),
        ]);
        assert_eq!(
            delta_task_config("delta-snapshot", Some(&bad_location)),
            Err(DELTA_SNAPSHOT_BAD_LOCATION.to_string())
        );
        let bad_target = config(&[
            ("source", "s3://lake/delta/events"),
            ("target", "gold.events"),
            ("targetLocation", "s3://lake/iceberg/events"),
        ]);
        assert_eq!(
            delta_task_config("delta-snapshot", Some(&bad_target)),
            Err(DELTA_SNAPSHOT_BAD_TARGET.to_string())
        );
        let shared = config(&[
            ("source", "s3://lake/delta/events"),
            ("target", "warehouse.gold.events"),
            ("targetLocation", "s3://lake/delta/events"),
        ]);
        assert_eq!(
            delta_task_config("delta-snapshot", Some(&shared)),
            Err(DELTA_SNAPSHOT_SHARED_LOCATION.to_string())
        );
    }

    fn ingest_task() -> PipelineTask {
        PipelineTask {
            name: "ingest".into(),
            kind: TaskKind::IngestFiles,
            depends_on: Vec::new(),
            sql: None,
            warehouse: None,
            connection: None,
            config: BTreeMap::new(),
            writes: Vec::new(),
            checks: Vec::new(),
            project: None,
            files: BTreeMap::new(),
            refresh: None,
            full_refresh: Vec::new(),
            agent: None,
            ingest_files: Some(PipelineIngestFiles {
                volume: Some("landing".into()),
                prefix: Some("events/".into()),
                glob: Some("*.json".into()),
                format: IngestFormat::Json,
                target: "warehouse.bronze.events".into(),
                mode: IngestMode::Append,
                merge_keys: Vec::new(),
                schema_evolution: SchemaEvolution::AddColumns,
                quarantine_table: None,
                checkpoint_table: Some("warehouse.meta.ingest_checkpoints".into()),
                format_options: BTreeMap::new(),
            }),
        }
    }

    #[test]
    fn ingest_files_task_accepts_a_volume_source_and_a_connection_source() {
        let task = ingest_task();
        assert_eq!(validate_ingest_files_task(&task), Ok(()));

        let mut with_connection = ingest_task();
        with_connection.ingest_files.as_mut().unwrap().volume = None;
        with_connection.connection = Some("lake-s3".into());
        assert_eq!(validate_ingest_files_task(&with_connection), Ok(()));
    }

    #[test]
    fn ingest_files_task_requires_exactly_one_source_and_no_config() {
        let mut missing = ingest_task();
        missing.ingest_files = None;
        assert_eq!(
            validate_ingest_files_task(&missing).unwrap_err(),
            "an ingest-files task needs an ingestFiles block"
        );

        let mut on_other_kind = ingest_task();
        on_other_kind.kind = TaskKind::Sql;
        assert_eq!(
            validate_ingest_files_task(&on_other_kind).unwrap_err(),
            "only an ingest-files task has an ingestFiles block"
        );

        let mut both = ingest_task();
        both.connection = Some("lake-s3".into());
        assert_eq!(
            validate_ingest_files_task(&both).unwrap_err(),
            "an ingest-files task needs exactly one of ingestFiles.volume and connection"
        );

        let mut neither = ingest_task();
        neither.ingest_files.as_mut().unwrap().volume = None;
        assert_eq!(
            validate_ingest_files_task(&neither).unwrap_err(),
            "an ingest-files task needs exactly one of ingestFiles.volume and connection"
        );

        let mut with_config = ingest_task();
        with_config.config.insert("anything".into(), "value".into());
        assert_eq!(
            validate_ingest_files_task(&with_config).unwrap_err(),
            "an ingest-files task cannot set config: its parameters belong in ingestFiles"
        );

        for volume in ["", "Upper", "-leading", "trailing-", "has_underscore"] {
            let mut bad = ingest_task();
            bad.ingest_files.as_mut().unwrap().volume = Some(volume.into());
            assert_eq!(
                validate_ingest_files_task(&bad).unwrap_err(),
                "ingestFiles.volume must be a volume name (1 to 40 lower-case letters, digits and dashes, starting with a letter)"
            );
        }
    }

    #[test]
    fn ingest_files_task_enforces_merge_keys() {
        let mut merge = ingest_task();
        {
            let ingest = merge.ingest_files.as_mut().unwrap();
            ingest.mode = IngestMode::Merge;
            ingest.merge_keys = vec!["id".into(), "day".into()];
        }
        assert_eq!(validate_ingest_files_task(&merge), Ok(()));

        let mut no_keys = merge.clone();
        no_keys.ingest_files.as_mut().unwrap().merge_keys.clear();
        assert_eq!(
            validate_ingest_files_task(&no_keys).unwrap_err(),
            "an ingest-files task in merge mode needs at least one mergeKeys entry"
        );

        let mut append_keys = ingest_task();
        append_keys.ingest_files.as_mut().unwrap().merge_keys = vec!["id".into()];
        assert_eq!(
            validate_ingest_files_task(&append_keys).unwrap_err(),
            "an ingest-files task names mergeKeys only in merge mode"
        );

        let mut duplicate = merge.clone();
        duplicate.ingest_files.as_mut().unwrap().merge_keys = vec!["id".into(), "id".into()];
        assert_eq!(
            validate_ingest_files_task(&duplicate).unwrap_err(),
            "ingest-files mergeKeys must name each column once"
        );

        let mut too_many = merge.clone();
        too_many.ingest_files.as_mut().unwrap().merge_keys =
            (0..17).map(|index| format!("key{index}")).collect();
        assert_eq!(
            validate_ingest_files_task(&too_many).unwrap_err(),
            "ingest-files mergeKeys names at most 16 columns"
        );

        for key in ["", "has\\backslash", "line\nbreak"] {
            let mut bad = merge.clone();
            bad.ingest_files.as_mut().unwrap().merge_keys = vec![key.into()];
            assert_eq!(
                validate_ingest_files_task(&bad).unwrap_err(),
                "ingest-files mergeKeys must name non-empty columns"
            );
        }
    }

    #[test]
    fn ingest_files_task_requires_relative_paths_and_three_part_tables() {
        for value in ["../secret", "a//b", "/absolute"] {
            for field in ["prefix", "glob"] {
                let mut bad = ingest_task();
                let ingest = bad.ingest_files.as_mut().unwrap();
                if field == "prefix" {
                    ingest.prefix = Some(value.into());
                } else {
                    ingest.glob = Some(value.into());
                }
                assert_eq!(
                    validate_ingest_files_task(&bad).unwrap_err(),
                    format!(
                        "ingest-files {field} must be a relative path without .., // or a leading /"
                    )
                );
            }
        }
        for value in ["has\\backslash", "line\nbreak"] {
            let mut bad = ingest_task();
            bad.ingest_files.as_mut().unwrap().prefix = Some(value.into());
            assert_eq!(
                validate_ingest_files_task(&bad).unwrap_err(),
                "ingest-files prefix must not contain backslash or control characters"
            );
        }

        let mut bad_target = ingest_task();
        bad_target.ingest_files.as_mut().unwrap().target = "warehouse.events".into();
        assert_eq!(
            validate_ingest_files_task(&bad_target).unwrap_err(),
            "ingestFiles.target must be catalog.schema.table"
        );

        let mut bad_quarantine = ingest_task();
        bad_quarantine
            .ingest_files
            .as_mut()
            .unwrap()
            .quarantine_table = Some("warehouse.bronze".into());
        assert_eq!(
            validate_ingest_files_task(&bad_quarantine).unwrap_err(),
            "ingestFiles.quarantineTable must be catalog.schema.table"
        );

        let mut bad_checkpoint = ingest_task();
        bad_checkpoint
            .ingest_files
            .as_mut()
            .unwrap()
            .checkpoint_table = Some("warehouse.meta.checkpoints.extra".into());
        assert_eq!(
            validate_ingest_files_task(&bad_checkpoint).unwrap_err(),
            "ingestFiles.checkpointTable must be catalog.schema.table"
        );

        for (quarantine, checkpoint) in [
            (Some("warehouse.bronze.events"), None),
            (None, Some("warehouse.bronze.events")),
            (Some("warehouse.meta.audit"), Some("warehouse.meta.audit")),
        ] {
            let mut bad = ingest_task();
            let ingest = bad.ingest_files.as_mut().unwrap();
            ingest.quarantine_table = quarantine.map(str::to_string);
            ingest.checkpoint_table = checkpoint.map(str::to_string);
            assert_eq!(
                validate_ingest_files_task(&bad).unwrap_err(),
                "ingestFiles target, quarantineTable and checkpointTable must name different tables"
            );
        }
    }

    #[test]
    fn ingest_files_task_bounds_and_allowlists_format_options() {
        let mut good = ingest_task();
        good.ingest_files.as_mut().unwrap().format_options = config(&[
            ("delimiter", ","),
            ("header", "true"),
            ("encoding", "UTF-8"),
            ("multiline", "false"),
            ("compression", "gzip"),
        ]);
        assert_eq!(validate_ingest_files_task(&good), Ok(()));

        let mut unknown = good.clone();
        unknown
            .ingest_files
            .as_mut()
            .unwrap()
            .format_options
            .insert("quote".into(), "\"".into());
        assert_eq!(
            validate_ingest_files_task(&unknown).unwrap_err(),
            "ingestFiles.formatOptions accepts only delimiter, header, encoding, multiline and compression (found `quote`)"
        );

        let mut too_many = ingest_task();
        too_many.ingest_files.as_mut().unwrap().format_options =
            (0..17).map(|i| (format!("k{i}"), "v".into())).collect();
        assert_eq!(
            validate_ingest_files_task(&too_many).unwrap_err(),
            "ingestFiles.formatOptions names at most 16 options"
        );

        let mut too_long = ingest_task();
        too_long
            .ingest_files
            .as_mut()
            .unwrap()
            .format_options
            .insert("delimiter".into(), "x".repeat(257));
        assert_eq!(
            validate_ingest_files_task(&too_long).unwrap_err(),
            "ingestFiles.formatOptions values are at most 256 characters"
        );

        for value in ["has\\backslash", "line\nbreak"] {
            let mut bad = ingest_task();
            bad.ingest_files
                .as_mut()
                .unwrap()
                .format_options
                .insert("delimiter".into(), value.into());
            assert_eq!(
                validate_ingest_files_task(&bad).unwrap_err(),
                "ingestFiles.formatOptions values must not contain backslash or control characters"
            );
        }
    }
}
