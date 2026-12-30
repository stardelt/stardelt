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

/// The groups exempt from a row filter or column mask unless a policy names its own.
pub fn default_policy_exempt_groups() -> Vec<String> {
    vec!["stardelt-admins".to_string()]
}

fn policy_group_list_ok(groups: &[String]) -> Result<(), String> {
    if groups.len() > 32 {
        return Err("a policy lists at most 32 groups".to_string());
    }
    let mut seen = std::collections::BTreeSet::new();
    for group in groups {
        let bytes = group.as_bytes();
        let ok = (1..=64).contains(&bytes.len())
            && bytes[0].is_ascii_alphanumeric()
            && bytes
                .iter()
                .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'.' | b'_' | b'-'));
        if !ok {
            return Err(format!(
                "group `{group}` must be 1 to 64 letters, digits and `.`, `_`, `-`, starting with a letter or digit"
            ));
        }
        if !seen.insert(group.as_str()) {
            return Err(format!("group `{group}` is listed twice"));
        }
    }
    Ok(())
}

fn policy_common_ok(
    schema: &str,
    table: &str,
    expression: &str,
    groups: &[String],
    exempt_groups: &[String],
    description: Option<&str>,
) -> Result<(), String> {
    let name_ok = |value: &str| {
        !value.trim().is_empty()
            && value.chars().count() <= 255
            && value.chars().all(|c| !c.is_control())
    };
    if !name_ok(schema) {
        return Err("policy schema must be 1 to 255 non-control characters".to_string());
    }
    if !name_ok(table) {
        return Err("policy table must be 1 to 255 non-control characters".to_string());
    }
    if let Some(description) = description
        && (description.chars().count() > 500 || description.chars().any(|c| c.is_control()))
    {
        return Err("policy description must be at most 500 non-control characters".to_string());
    }
    validate_policy_expression(expression)?;
    policy_group_list_ok(groups)?;
    policy_group_list_ok(exempt_groups)?;
    if groups
        .iter()
        .any(|group| exempt_groups.iter().any(|exempt| exempt == group))
    {
        return Err("a policy group cannot also be an exempt group".to_string());
    }
    Ok(())
}

/// A SQL predicate applied to every query reading `schema.table` for the listed groups.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct RowFilterPolicy {
    #[schemars(length(min = 1, max = 255))]
    pub schema: String,
    #[schemars(length(min = 1, max = 255))]
    pub table: String,
    #[schemars(length(max = 512))]
    pub expression: String,
    #[schemars(length(max = 32), inner(length(min = 1, max = 64)))]
    pub groups: Vec<String>,
    #[serde(default = "default_policy_exempt_groups")]
    #[schemars(length(max = 32), inner(length(min = 1, max = 64)))]
    pub exempt_groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 500))]
    pub description: Option<String>,
}

impl RowFilterPolicy {
    /// The rules the schema enforces, repeated for the controller and the tests.
    pub fn validate(&self) -> Result<(), String> {
        policy_common_ok(
            &self.schema,
            &self.table,
            &self.expression,
            &self.groups,
            &self.exempt_groups,
            self.description.as_deref(),
        )
    }
}

/// A replacement expression for one column of `schema.table` for the listed groups.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ColumnMaskPolicy {
    #[schemars(length(min = 1, max = 255))]
    pub schema: String,
    #[schemars(length(min = 1, max = 255))]
    pub table: String,
    #[schemars(length(min = 1, max = 255))]
    pub column: String,
    #[schemars(length(max = 512))]
    pub expression: String,
    #[schemars(length(max = 32), inner(length(min = 1, max = 64)))]
    pub groups: Vec<String>,
    #[serde(default = "default_policy_exempt_groups")]
    #[schemars(length(max = 32), inner(length(min = 1, max = 64)))]
    pub exempt_groups: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 500))]
    pub description: Option<String>,
}

impl ColumnMaskPolicy {
    /// The rules the schema enforces, repeated for the controller and the tests.
    pub fn validate(&self) -> Result<(), String> {
        let column_ok = !self.column.trim().is_empty()
            && self.column.chars().count() <= 255
            && self.column.chars().all(|c| !c.is_control());
        if !column_ok {
            return Err("policy column must be 1 to 255 non-control characters".to_string());
        }
        policy_common_ok(
            &self.schema,
            &self.table,
            &self.expression,
            &self.groups,
            &self.exempt_groups,
            self.description.as_deref(),
        )
    }
}

/// SQL keywords that may not appear in a policy expression.
const FORBIDDEN_POLICY_KEYWORDS: &[&str] = &[
    "SELECT",
    "FROM",
    "WITH",
    "UNION",
    "INTERSECT",
    "EXCEPT",
    "INSERT",
    "UPDATE",
    "DELETE",
    "MERGE",
    "DROP",
    "CREATE",
    "ALTER",
    "GRANT",
    "REVOKE",
    "CALL",
    "EXECUTE",
    "TABLE",
    "VALUES",
    "JOIN",
    "LATERAL",
    "UNNEST",
    "INTO",
    "SET",
    "SHOW",
    "DESCRIBE",
    "EXPLAIN",
    "USE",
    "PREPARE",
    "DEALLOCATE",
];

/// Keywords that may stand before a parenthesized expression without being a function call.
const POLICY_SYNTAX_BEFORE_PAREN: &[&str] = &[
    "IN", "NOT", "AND", "OR", "CASE", "WHEN", "THEN", "ELSE", "END", "IS", "BETWEEN", "LIKE",
    "ILIKE", "ESCAPE", "DISTINCT", "AS", "TRUE", "FALSE", "NULL", "EXISTS", "ANY", "ALL", "SOME",
];

/// Safe scalar and cast functions a policy expression may call.
const ALLOWED_POLICY_FUNCTIONS: &[&str] = &[
    "abs",
    "acos",
    "asin",
    "atan",
    "atan2",
    "bit_count",
    "bitwise_and",
    "bitwise_not",
    "bitwise_or",
    "bitwise_xor",
    "cbrt",
    "ceil",
    "ceiling",
    "char_length",
    "character_length",
    "chr",
    "coalesce",
    "concat",
    "concat_ws",
    "contains",
    "cos",
    "cosh",
    "crc32",
    "date",
    "date_add",
    "date_diff",
    "date_format",
    "date_parse",
    "date_trunc",
    "day",
    "day_of_month",
    "day_of_week",
    "day_of_year",
    "degrees",
    "dow",
    "doy",
    "element_at",
    "ends_with",
    "exp",
    "extract",
    "floor",
    "format",
    "format_datetime",
    "from_base64",
    "from_base64url",
    "from_hex",
    "from_iso8601_date",
    "from_iso8601_timestamp",
    "from_unixtime",
    "from_utf8",
    "greatest",
    "hex",
    "hour",
    "hypot",
    "if",
    "ifnull",
    "initcap",
    "is_finite",
    "is_infinite",
    "is_json_scalar",
    "is_nan",
    "json_array",
    "json_exists",
    "json_extract",
    "json_extract_scalar",
    "json_format",
    "json_parse",
    "json_query",
    "json_size",
    "json_value",
    "least",
    "left",
    "length",
    "ln",
    "log",
    "log10",
    "log2",
    "lower",
    "lpad",
    "ltrim",
    "md5",
    "millisecond",
    "minute",
    "mod",
    "month",
    "nanosecond",
    "now",
    "nullif",
    "octet_length",
    "parse_datetime",
    "parse_duration",
    "position",
    "pow",
    "power",
    "quarter",
    "radians",
    "regexp_count",
    "regexp_extract",
    "regexp_extract_all",
    "regexp_like",
    "regexp_position",
    "regexp_replace",
    "regexp_split",
    "replace",
    "reverse",
    "right",
    "round",
    "rpad",
    "rtrim",
    "second",
    "sha1",
    "sha256",
    "sha512",
    "sign",
    "sin",
    "sinh",
    "split",
    "split_part",
    "sqrt",
    "starts_with",
    "strpos",
    "substr",
    "substring",
    "tan",
    "tanh",
    "timezone_hour",
    "timezone_minute",
    "timestamp",
    "timestamp_object",
    "to_base64",
    "to_base64url",
    "to_char",
    "to_date",
    "to_hex",
    "to_iso8601",
    "to_timestamp",
    "to_unixtime",
    "to_utf8",
    "translate",
    "trim",
    "trunc",
    "truncate",
    "try",
    "try_cast",
    "typeof",
    "ucase",
    "upper",
    "url_decode",
    "url_encode",
    "uuid",
    "week",
    "week_of_year",
    "year",
    "cast",
];

/// Check a row-filter predicate or column-mask expression before it reaches Trino.
///
/// The expression must be printable ASCII up to 512 characters, may not carry statement
/// separators or comments, must have balanced parentheses and closed quotes, may not name
/// a data-modifying or query keyword, and may only call allowlisted scalar/cast functions.
pub fn validate_policy_expression(expr: &str) -> Result<(), String> {
    if expr.is_empty() || expr.trim().is_empty() {
        return Err("policy expression must not be empty".to_string());
    }
    if expr.len() > 512 {
        return Err("policy expression must be at most 512 characters".to_string());
    }
    if !expr.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return Err("policy expression must be printable ASCII".to_string());
    }
    for (bad, label) in [
        (";", "semicolon"),
        ("--", "SQL comment"),
        ("/*", "block comment"),
        ("*/", "block comment"),
        ("\\", "backslash"),
        ("$", "dollar sign"),
        ("`", "backtick"),
    ] {
        if expr.contains(bad) {
            return Err(format!("policy expression must not contain {label}"));
        }
    }

    let bytes = expr.as_bytes();
    // Match the CRD CEL rule: forbidden keywords are refused anywhere in the
    // expression, including inside quoted literals.
    let mut word_i = 0;
    while word_i < bytes.len() {
        if bytes[word_i].is_ascii_alphanumeric() || bytes[word_i] == b'_' {
            let start = word_i;
            word_i += 1;
            while word_i < bytes.len()
                && (bytes[word_i].is_ascii_alphanumeric() || bytes[word_i] == b'_')
            {
                word_i += 1;
            }
            let upper = expr[start..word_i].to_ascii_uppercase();
            if FORBIDDEN_POLICY_KEYWORDS.contains(&upper.as_str()) {
                return Err(format!("policy expression must not use `{upper}`"));
            }
        } else {
            word_i += 1;
        }
    }
    let mut i = 0;
    let mut depth: i32 = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        if byte == b'\'' || byte == b'"' {
            let quote = byte;
            let start = i;
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == quote {
                    if i + 1 < bytes.len() && bytes[i + 1] == quote {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(format!(
                    "policy expression has an unclosed quote at character {}",
                    start + 1
                ));
            }
            continue;
        }
        if byte == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if byte == b')' {
            depth -= 1;
            if depth < 0 {
                return Err("policy expression has unbalanced parentheses".to_string());
            }
            i += 1;
            continue;
        }
        if byte.is_ascii_alphabetic() || byte == b'_' {
            let start = i;
            i += 1;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &expr[start..i];
            let upper = word.to_ascii_uppercase();
            let mut j = i;
            while j < bytes.len() && bytes[j] == b' ' {
                j += 1;
            }
            if j < bytes.len() && bytes[j] == b'(' {
                let lower = word.to_ascii_lowercase();
                if !ALLOWED_POLICY_FUNCTIONS.contains(&lower.as_str())
                    && !POLICY_SYNTAX_BEFORE_PAREN.contains(&upper.as_str())
                {
                    return Err(format!(
                        "function `{word}` is not allowed in a policy expression"
                    ));
                }
                let mut k = start;
                while k > 0 && bytes[k - 1] == b' ' {
                    k -= 1;
                }
                if k > 0 && bytes[k - 1] == b'.' {
                    return Err(
                        "qualified function calls are not allowed in a policy expression"
                            .to_string(),
                    );
                }
            }
            continue;
        }
        i += 1;
    }
    if depth != 0 {
        return Err("policy expression has unbalanced parentheses".to_string());
    }
    Ok(())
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
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, r.groups.all(g, r.groups.exists_one(h, h == g)))",
        "message": "rowFilters groups must not contain duplicates"
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, r.exemptGroups.all(g, r.exemptGroups.exists_one(h, h == g)))",
        "message": "rowFilters exemptGroups must not contain duplicates"
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, r.groups.all(g, !(g in r.exemptGroups)))",
        "message": "rowFilters groups and exemptGroups must be disjoint"
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, r.expression.size() <= 512 && r.expression.size() > 0)",
        "message": "rowFilters expression must be 1 to 512 characters"
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, !r.expression.contains(';') && !r.expression.contains('--') && !r.expression.contains('/*') && !r.expression.contains('*/') && !r.expression.contains('\\\\') && !r.expression.contains('$') && !r.expression.contains('`'))",
        "message": "rowFilters expression must not contain SQL comments, statement separators or forbidden characters"
    },
    {
        "rule": "!has(self.rowFilters) || self.rowFilters.all(r, !r.expression.matches('(?i).*(^|[^A-Za-z0-9_])(SELECT|FROM|WITH|UNION|INTERSECT|EXCEPT|INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER|GRANT|REVOKE|CALL|EXECUTE|TABLE|VALUES|JOIN|LATERAL|UNNEST|INTO|SET|SHOW|DESCRIBE|EXPLAIN|USE|PREPARE|DEALLOCATE)([^A-Za-z0-9_]|$).*'))",
        "message": "rowFilters expression must not contain forbidden SQL keywords"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, m.groups.all(g, m.groups.exists_one(h, h == g)))",
        "message": "columnMasks groups must not contain duplicates"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, m.exemptGroups.all(g, m.exemptGroups.exists_one(h, h == g)))",
        "message": "columnMasks exemptGroups must not contain duplicates"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, m.groups.all(g, !(g in m.exemptGroups)))",
        "message": "columnMasks groups and exemptGroups must be disjoint"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, m.expression.size() <= 512 && m.expression.size() > 0)",
        "message": "columnMasks expression must be 1 to 512 characters"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, !m.expression.contains(';') && !m.expression.contains('--') && !m.expression.contains('/*') && !m.expression.contains('*/') && !m.expression.contains('\\\\') && !m.expression.contains('$') && !m.expression.contains('`'))",
        "message": "columnMasks expression must not contain SQL comments, statement separators or forbidden characters"
    },
    {
        "rule": "!has(self.columnMasks) || self.columnMasks.all(m, !m.expression.matches('(?i).*(^|[^A-Za-z0-9_])(SELECT|FROM|WITH|UNION|INTERSECT|EXCEPT|INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER|GRANT|REVOKE|CALL|EXECUTE|TABLE|VALUES|JOIN|LATERAL|UNNEST|INTO|SET|SHOW|DESCRIBE|EXPLAIN|USE|PREPARE|DEALLOCATE)([^A-Za-z0-9_]|$).*'))",
        "message": "columnMasks expression must not contain forbidden SQL keywords"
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
    /// Row-level filters applied by Trino to queries on the listed tables.
    #[serde(default, rename = "rowFilters", skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 50))]
    pub row_filters: Vec<RowFilterPolicy>,
    /// Column masks applied by Trino to the listed columns.
    #[serde(default, rename = "columnMasks", skip_serializing_if = "Vec::is_empty")]
    #[schemars(length(max = 100))]
    pub column_masks: Vec<ColumnMaskPolicy>,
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
        if self.row_filters.len() > 50 {
            return Err("at most 50 rowFilters".to_string());
        }
        for policy in &self.row_filters {
            policy.validate().map_err(|e| format!("rowFilters: {e}"))?;
        }
        if self.column_masks.len() > 100 {
            return Err("at most 100 columnMasks".to_string());
        }
        for policy in &self.column_masks {
            policy.validate().map_err(|e| format!("columnMasks: {e}"))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_expression_validator_accepts_scalars_and_casts() {
        for expression in [
            "country = 'de'",
            "region IN ('eu', 'uk') AND amount > 10",
            "lower(name) LIKE 'a%'",
            "CAST(amount AS VARCHAR) = '1'",
            "CASE WHEN active THEN id ELSE 0 END > 0",
        ] {
            assert!(
                validate_policy_expression(expression).is_ok(),
                "{expression:?} should be valid"
            );
        }
    }

    #[test]
    fn policy_expression_validator_refuses_injection_and_unknown_functions() {
        for expression in [
            "a; DROP TABLE x",
            "a -- comment",
            "a /* comment */",
            "a \\ b",
            "a $ b",
            "a ` b",
            "(a = 1",
            "a = 1)",
            "name = 'unclosed",
            "SELECT * FROM t",
            "status = 'set'",
            "name LIKE '%update%'",
            "unknown_fn(amount)",
            "system.read_file('/etc/passwd')",
        ] {
            assert!(
                validate_policy_expression(expression).is_err(),
                "{expression:?} should be refused"
            );
        }
        assert!(validate_policy_expression(&"a".repeat(513)).is_err());
        assert!(validate_policy_expression("caf\u{e9}").is_err());
    }

    #[test]
    fn row_filter_and_column_mask_policies_default_exempt_groups() {
        let filter: RowFilterPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers",
            "expression": "country = 'de'", "groups": ["finops"]
        }))
        .unwrap();
        assert_eq!(filter.exempt_groups, vec!["stardelt-admins".to_string()]);
        assert!(filter.validate().is_ok());

        let mask: ColumnMaskPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers", "column": "email",
            "expression": "'redacted'", "groups": ["finops"],
            "exemptGroups": ["stardelt-admins", "auditors"]
        }))
        .unwrap();
        assert_eq!(
            mask.exempt_groups,
            vec!["stardelt-admins".to_string(), "auditors".to_string()]
        );
        assert!(mask.validate().is_ok());

        let overlap: RowFilterPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers",
            "expression": "country = 'de'", "groups": ["finops"],
            "exemptGroups": ["finops"]
        }))
        .unwrap();
        assert!(overlap.validate().unwrap_err().contains("exempt"));
    }

    #[test]
    fn policy_group_lists_are_bounded_and_well_formed() {
        let too_many: Vec<String> = (0..33).map(|i| format!("group-{i}")).collect();
        let filter: RowFilterPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers",
            "expression": "country = 'de'", "groups": too_many
        }))
        .unwrap();
        assert!(filter.validate().unwrap_err().contains("at most 32 groups"));

        let too_long: ColumnMaskPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers", "column": "email",
            "expression": "'redacted'", "groups": ["a".repeat(65)]
        }))
        .unwrap();
        assert!(too_long.validate().is_err());

        let empty: RowFilterPolicy = serde_json::from_value(serde_json::json!({
            "schema": "shop", "table": "customers",
            "expression": "country = 'de'", "groups": [""]
        }))
        .unwrap();
        assert!(empty.validate().is_err());
    }
}
