//! The `Catalog` kind (#1628 slice S4): a data domain inside a `Lakehouse` with its storage,
//! owner, grants and automatic maintenance policy, its validation and status. The definitions
//! moved here byte for byte; the operator re-exports every name from `crd.rs`, so
//! `chart/crds/` and `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::sql_warehouse::LakehouseRef;

/// What a grant lets a group do with a catalog (decision D21, internal note
/// `design/multitenant-catalogs.md` §5.2). Six verbs exist; `use` belongs to compute (`SqlWarehouse`)
/// and is not a data verb. There is no deny, no `ALL PRIVILEGES` and no per-column verb.
#[derive(
    Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, PartialOrd, Ord,
)]
#[serde(rename_all = "lowercase")]
pub enum DataVerb {
    /// Metadata and existence only; no rows.
    Browse,
    /// Read data.
    Select,
    /// Insert, update, delete, merge, alter.
    Write,
    /// Create schemas and tables inside the catalog.
    Create,
    /// Grant, revoke, transfer ownership, drop and rename the catalog.
    Manage,
}

/// One group, one verb. Subjects are groups, never people.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct CatalogGrant {
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub group: String,
    pub verb: DataVerb,
}

/// A reference to one key of a Secret in the same namespace.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct SecretKeySelector {
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
    )]
    pub name: String,
    #[schemars(length(min = 1, max = 253), regex(pattern = r"^[-._a-zA-Z0-9]+$"))]
    pub key: String,
}

/// Where a catalog's data files live. Omitted: the `Lakehouse`'s storage defaults.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct CatalogStorage {
    /// An isolated bucket per catalog.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(
        length(min = 3, max = 63),
        regex(pattern = r"^[a-z0-9][a-z0-9.-]*[a-z0-9]$")
    )]
    pub bucket: Option<String>,
    /// Required where all catalogs share one bucket (the demo profile); no leading slash, no `..`.
    #[serde(default, rename = "keyPrefix", skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 512), regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_./-]*$"))]
    pub key_prefix: Option<String>,
    /// The per-catalog storage identity. A reference only: the Secret is never part of this resource.
    #[serde(
        default,
        rename = "credentialSecretRef",
        skip_serializing_if = "Option::is_none"
    )]
    pub credential_secret_ref: Option<SecretKeySelector>,
}

/// Where a catalog's data comes from: this environment (`internal`, the default) or another
/// stardelt environment's Iceberg REST catalog (`external`).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum CatalogSource {
    #[default]
    Internal,
    External,
}

/// The remote Iceberg REST catalog an external `Catalog` reads (#71 Option A: read-only in v1).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ExternalCatalogSpec {
    /// Name of a group `iceberg-rest` `Connection` in the same namespace that holds
    /// the remote catalog URI, warehouse name, and OIDC/token credentials.
    #[serde(rename = "connectionRef")]
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub connection_ref: String,
    /// Read-only in v1 (#71 Option A).
    #[serde(default = "default_external_read_only", rename = "readOnly")]
    pub read_only: bool,
    /// Optional source environment label shown in Nova (e.g. `prod`, `eu-central`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 40), regex(pattern = r"^[a-z0-9][a-z0-9._-]*$"))]
    pub environment: Option<String>,
}

fn default_external_read_only() -> bool {
    true
}

/// `Catalog.spec.maintenance`: the automatic Iceberg table maintenance policy (platform#129).
/// On by default and conservative; `excludeTables` opts a table out.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct MaintenanceSpec {
    /// Five-field cron; the default is 02:00 every day. A `Catalog` that keeps this
    /// default is staggered by name at reconcile time (operator#490); any other value is
    /// applied verbatim.
    #[serde(default = "default_maintenance_schedule")]
    #[schemars(regex(pattern = r"^(\S+\s+){4}\S+$"))]
    pub schedule: String,
    #[serde(default)]
    pub optimize: OptimizeSpec,
    #[serde(default, rename = "expireSnapshots")]
    pub expire_snapshots: ExpireSnapshotsSpec,
    #[serde(default, rename = "removeOrphanFiles")]
    pub remove_orphan_files: RemoveOrphanFilesSpec,
    /// Tables (`schema.table`) this policy never touches.
    #[serde(default, rename = "excludeTables")]
    #[schemars(length(max = 100))]
    pub exclude_tables: Vec<String>,
}

fn default_maintenance_schedule() -> String {
    MaintenanceSpec::DEFAULT_SCHEDULE.to_string()
}

impl Default for MaintenanceSpec {
    fn default() -> Self {
        Self {
            schedule: default_maintenance_schedule(),
            optimize: OptimizeSpec::default(),
            expire_snapshots: ExpireSnapshotsSpec::default(),
            remove_orphan_files: RemoveOrphanFilesSpec::default(),
            exclude_tables: Vec::new(),
        }
    }
}

impl MaintenanceSpec {
    /// The schedule a `Catalog` carries when it sets none. It is staggered per catalog by
    /// the maintenance controller (`maintenance::effective_schedule`), so nine catalogs do
    /// not start their runs in the same second (operator#490).
    pub const DEFAULT_SCHEDULE: &'static str = "0 2 * * *";

    /// The rules the engine enforces at run time, repeated here so a bad policy is refused when
    /// the resource is written. Trino's `iceberg.expire-snapshots.min-retention` and
    /// `iceberg.remove-orphan-files.min-retention` are 7 days; a smaller value fails every run.
    pub fn validate(&self) -> Result<(), String> {
        if self.optimize.min_small_files < 1 {
            return Err("maintenance.optimize.minSmallFiles must be at least 1".to_string());
        }
        for (field, value) in [
            ("expireSnapshots", &self.expire_snapshots.retention),
            ("removeOrphanFiles", &self.remove_orphan_files.retention),
        ] {
            let days = value
                .strip_suffix('d')
                .and_then(|d| d.parse::<u32>().ok())
                .ok_or_else(|| format!("maintenance.{field}.retention must look like `7d`"))?;
            if days < 7 {
                return Err(format!(
                    "maintenance.{field}.retention must be at least 7d (the engine's minimum)"
                ));
            }
        }
        Ok(())
    }
}

/// Compaction: files smaller than the threshold are rewritten when at least `minSmallFiles` exist.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct OptimizeSpec {
    #[serde(default = "default_file_size_threshold", rename = "fileSizeThreshold")]
    #[schemars(regex(pattern = r"^[1-9][0-9]*(MB|GB)$"))]
    pub file_size_threshold: String,
    #[serde(default = "default_min_small_files", rename = "minSmallFiles")]
    #[schemars(range(min = 1))]
    pub min_small_files: i32,
}

fn default_file_size_threshold() -> String {
    "128MB".to_string()
}

fn default_min_small_files() -> i32 {
    20
}

impl Default for OptimizeSpec {
    fn default() -> Self {
        Self {
            file_size_threshold: default_file_size_threshold(),
            min_small_files: default_min_small_files(),
        }
    }
}

/// Snapshot expiry. The engine's minimum is 7 days (`iceberg.expire-snapshots.min-retention`),
/// so `retention` is a minimum, not a preference. The schema refuses a shorter retention;
/// `MaintenanceSpec::validate` repeats the rule because no controller runs it yet.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ExpireSnapshotsSpec {
    #[serde(default = "default_retention")]
    #[schemars(regex(pattern = r"^([7-9]|[1-9][0-9]+)d$"))]
    pub retention: String,
}

/// Orphan-file removal. The engine's minimum is 7 days
/// (`iceberg.remove-orphan-files.min-retention`). The schema refuses a shorter retention;
/// `MaintenanceSpec::validate` repeats the rule because no controller runs it yet.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct RemoveOrphanFilesSpec {
    #[serde(default = "default_retention")]
    #[schemars(regex(pattern = r"^([7-9]|[1-9][0-9]+)d$"))]
    pub retention: String,
}

fn default_retention() -> String {
    "7d".to_string()
}

impl Default for ExpireSnapshotsSpec {
    fn default() -> Self {
        Self {
            retention: default_retention(),
        }
    }
}

impl Default for RemoveOrphanFilesSpec {
    fn default() -> Self {
        Self {
            retention: default_retention(),
        }
    }
}

/// How strict write governance is for a catalog (stardelt#4225): `sandbox` allows direct
/// writes, `curated` defaults pipelines and agents to proposals, and `production` requires
/// administrator or owner approval for destructive and schema-breaking SQL.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum CatalogSupervision {
    #[default]
    Sandbox,
    Curated,
    Production,
}

impl CatalogSupervision {
    /// The lower-case name used in the CRD and the API.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sandbox => "sandbox",
            Self::Curated => "curated",
            Self::Production => "production",
        }
    }
}

/// One data domain inside the catalog software of a `Lakehouse`: its storage, its owner and its
/// grants. `metadata.name` is the name users type (`finance.orders`) and the name of the
/// catalog's warehouse; there is no alias.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Catalog",
    namespaced,
    status = "CatalogDomainStatus",
    shortname = "cat",
    doc = "A data domain: a catalog with its storage location, an owner group and grants."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.grants.all(g, self.grants.exists_one(h, h.group == g.group && h.verb == g.verb))",
        "message": "each group may hold each verb once"
    },
    {
        "rule": "!has(self.storage) || !has(self.storage.keyPrefix) || (!self.storage.keyPrefix.contains('..') && !self.storage.keyPrefix.contains('//'))",
        "message": "storage.keyPrefix must not contain .. or //"
    },
    {
        "rule": "!has(self.tags) || self.tags.all(t, self.tags.exists_one(u, u == t))",
        "message": "spec.tags names each tag once"
    },
    {
        "rule": "self.source != 'external' || (has(self.external) && self.external.readOnly == true)",
        "message": "external catalogs must set spec.external with readOnly: true in v1"
    },
    {
        "rule": "self.source == 'external' || !has(self.external)",
        "message": "spec.external is only valid when spec.source is external"
    },
    {
        "rule": "self.source != 'external' || !has(self.storage)",
        "message": "external catalogs must not set spec.storage"
    },
    {
        "rule": "self.source != 'external' || self.grants.all(g, g.verb != 'write' && g.verb != 'create')",
        "message": "external read-only catalogs cannot grant write or create"
    }
]))]
pub struct CatalogDomainSpec {
    #[serde(rename = "lakehouseRef")]
    pub lakehouse_ref: LakehouseRef,
    #[serde(
        default,
        rename = "displayName",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(max = 100))]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 500))]
    pub description: Option<String>,
    /// Exactly one group. Ownership means `manage` and does not mean `select`.
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage: Option<CatalogStorage>,
    /// Where the catalog's data comes from: `internal` (the default) or `external`.
    #[serde(default)]
    pub source: CatalogSource,
    /// The remote Iceberg REST catalog to read; only valid with `source: external`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<ExternalCatalogSpec>,
    #[serde(default)]
    #[schemars(length(max = 50))]
    pub grants: Vec<CatalogGrant>,
    /// Free tags, each `key` or `key=value` (lower-case letters, digits, dashes and
    /// underscores, each part 1 to 32, starting with a letter or digit), at most 20 and
    /// unique.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 20),
        inner(
            length(max = 65),
            regex(pattern = r"^[a-z0-9][a-z0-9_-]{0,31}(=[a-z0-9][a-z0-9_-]{0,31})?$")
        )
    )]
    pub tags: Vec<String>,
    /// True: the owner cannot grant on this catalog; only platform administrators can.
    #[serde(default, rename = "managedAccess")]
    pub managed_access: bool,
    /// The automatic Iceberg maintenance policy (platform#129): compaction, snapshot expiry and
    /// orphan-file removal, daily at 02:00 unless changed. On by default.
    #[serde(default)]
    pub maintenance: MaintenanceSpec,
    /// Write-governance tier; omitted means `sandbox` (or `production` where the legacy
    /// `stardelt.io/environment: production` label is set).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supervision: Option<CatalogSupervision>,
}

/// Trino catalog names that are taken by the engine or by the platform.
const RESERVED_CATALOG_NAMES: [&str; 6] = [
    "system",
    "information_schema",
    "memory",
    "tpch",
    "tpcds",
    "jmx",
];

/// A tag: `key` or `key=value`, each part 1 to 32 lower-case letters, digits, dashes and
/// underscores, starting with a letter or digit.
fn valid_tag(tag: &str) -> bool {
    fn part_ok(part: &str) -> bool {
        let bytes = part.as_bytes();
        (1..=32).contains(&bytes.len())
            && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
            && bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-' || *b == b'_')
    }
    match tag.split_once('=') {
        Some((key, value)) => part_ok(key) && part_ok(value),
        None => part_ok(tag),
    }
}

impl CatalogDomainSpec {
    /// The rules the schema enforces, repeated for the controller and the tests, plus the name:
    /// it becomes a Trino catalog and a Lakekeeper warehouse, so it is an unquoted SQL identifier
    /// (lower-case letters and digits, starting with a letter, 1 to 40) and not a reserved name.
    pub fn validate(&self, name: &str) -> Result<(), String> {
        let bytes = name.as_bytes();
        let name_ok = !name.is_empty()
            && name.len() <= 40
            && bytes[0].is_ascii_lowercase()
            && bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit());
        if !name_ok {
            return Err(format!(
                "catalog name `{name}` must be 1 to 40 lower-case letters and digits, starting with a letter (it is a SQL identifier)"
            ));
        }
        if RESERVED_CATALOG_NAMES.contains(&name) {
            return Err(format!("catalog name `{name}` is reserved"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for grant in &self.grants {
            if !seen.insert((grant.group.as_str(), grant.verb)) {
                return Err(format!(
                    "group `{}` holds `{:?}` twice",
                    grant.group, grant.verb
                ));
            }
        }
        if let Some(prefix) = self.storage.as_ref().and_then(|s| s.key_prefix.as_deref())
            && (prefix.contains("..") || prefix.contains("//"))
        {
            return Err("storage.keyPrefix must not contain .. or //".to_string());
        }
        if self.tags.len() > 20 {
            return Err("at most 20 tags".to_string());
        }
        let mut tags = std::collections::BTreeSet::new();
        for tag in &self.tags {
            if !valid_tag(tag) {
                return Err(format!(
                    "tag `{tag}` must be key or key=value: each part 1 to 32 lower-case letters, digits, dashes or underscores, starting with a letter or digit"
                ));
            }
            if !tags.insert(tag.as_str()) {
                return Err(format!("tags must be unique: `{tag}` appears twice"));
            }
        }
        if self.source == CatalogSource::External {
            let Some(external) = &self.external else {
                return Err(
                    "external catalogs must set spec.external with readOnly: true in v1"
                        .to_string(),
                );
            };
            if !external.read_only {
                return Err(
                    "external catalogs must set spec.external with readOnly: true in v1"
                        .to_string(),
                );
            }
            // Mirrors the `connectionRef` schema rule: 1 to 63 lower-case letters, digits or
            // dashes, starting and ending with a letter or digit.
            let reference = external.connection_ref.as_bytes();
            let reference_ok = !reference.is_empty()
                && reference.len() <= 63
                && reference
                    .iter()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
                && (reference[0].is_ascii_lowercase() || reference[0].is_ascii_digit())
                && (reference[reference.len() - 1].is_ascii_lowercase()
                    || reference[reference.len() - 1].is_ascii_digit());
            if !reference_ok {
                return Err(
                    "external.connectionRef must be 1 to 63 lower-case letters, digits or dashes, starting and ending with a letter or digit"
                        .to_string(),
                );
            }
            // Mirrors the `environment` schema rule: 1 to 40 lower-case letters, digits, `.`,
            // `_` or `-`, starting with a letter or digit.
            if let Some(environment) = &external.environment {
                let value = environment.as_bytes();
                let environment_ok = !value.is_empty()
                    && value.len() <= 40
                    && (value[0].is_ascii_lowercase() || value[0].is_ascii_digit())
                    && value.iter().all(|b| {
                        b.is_ascii_lowercase()
                            || b.is_ascii_digit()
                            || matches!(*b, b'.' | b'_' | b'-')
                    });
                if !environment_ok {
                    return Err(
                        "external.environment must be 1 to 40 lower-case letters, digits, `.`, `_` or `-`, starting with a letter or digit"
                            .to_string(),
                    );
                }
            }
            if self.storage.is_some() {
                return Err("external catalogs must not set spec.storage".to_string());
            }
            if self
                .grants
                .iter()
                .any(|g| matches!(g.verb, DataVerb::Write | DataVerb::Create))
            {
                return Err("external read-only catalogs cannot grant write or create".to_string());
            }
        } else if self.external.is_some() {
            return Err("spec.external is only valid when spec.source is external".to_string());
        }
        self.maintenance.validate()?;
        Ok(())
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct CatalogDomainStatus {
    #[serde(default)]
    pub phase: String,
    /// The Lakekeeper warehouse id, so Nova and the access bridge never guess it by name.
    #[serde(
        default,
        rename = "warehouseId",
        skip_serializing_if = "Option::is_none"
    )]
    pub warehouse_id: Option<String>,
    /// The Trino catalog name actually rendered.
    #[serde(
        default,
        rename = "catalogName",
        skip_serializing_if = "Option::is_none"
    )]
    pub catalog_name: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
    /// The newest finished maintenance Job's result (operator#476 slice c).
    #[serde(
        default,
        rename = "maintenance",
        skip_serializing_if = "Option::is_none"
    )]
    pub maintenance: Option<MaintenanceStatus>,
}

/// What the newest finished `maint-<name>` Job did (operator#476 slice c).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceStatus {
    /// The Job's `status.completionTime`, RFC 3339.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run: Option<String>,
    /// `Succeeded` when the Job succeeded, `Failed` otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_result: Option<String>,
    /// The summary line's `tablesDone`; absent when the log held no summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tables_done: Option<i64>,
    /// The summary line's `tablesFailed`; absent when the log held no summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tables_failed: Option<i64>,
}
