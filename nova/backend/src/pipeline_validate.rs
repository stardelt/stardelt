//! Pure request and task-configuration validation for pipeline writes: the rules of the
//! `Pipeline` CRD and of the loader (`demos/dags/stardelt_pipelines/plan.py`), with the same
//! error sentences so Nova refuses exactly what the loader refuses. Extracted from
//! `pipelines.rs` with no behaviour change (B1 budget slice 2).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::notebooks;
use crate::pipelines::{
    AgentRequest, DbtRequest, DeltaCopyRequest, DeltaSnapshotRequest, NotebookRequest, Publish,
    PythonRequest, QualityRequest, SparkPipelineRequest, SparkPipelineShape, valid_dbt_project,
};

/// The longest statement a scheduled pipeline may carry.
pub(crate) const MAX_STATEMENT_CHARS: usize = 20_000;

pub(crate) fn invalid_name() -> &'static str {
    "name must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
}

pub(crate) fn invalid_sql() -> &'static str {
    "give the statement to run (up to 20,000 characters)"
}

/// `sql`, trimmed: not empty, at most 20,000 characters, no NUL; one trailing `;` is dropped so
/// the loader does not have to guess. Answers the statement as it is stored.
pub(crate) fn validate_sql(sql: &str) -> Result<String, String> {
    let trimmed = sql.trim();
    let statement = trimmed
        .strip_suffix(';')
        .map(str::trim_end)
        .unwrap_or(trimmed);
    if statement.is_empty()
        || statement.chars().count() > MAX_STATEMENT_CHARS
        || statement.contains('\0')
    {
        return Err(invalid_sql().into());
    }
    Ok(statement.to_string())
}

/// At most this many `${params.<name>}` values per schedule (#223).
pub(crate) const MAX_PARAMS: usize = 16;
/// The longest parameter value the resource may carry.
pub(crate) const MAX_PARAM_VALUE_CHARS: usize = 256;

pub(crate) const PARAM_NAMES: &str =
    "parameter names are lower-case letters, digits and underscores";
pub(crate) const TOO_MANY_PARAMS: &str = "at most 16 parameters";
pub(crate) const PARAM_VALUE_TOO_LONG: &str = "a parameter value is at most 256 characters";
pub(crate) const PARAM_VALUE_NUL: &str = "a parameter value cannot contain NUL";

/// `^[a-z][a-z0-9_]{0,31}$`: the names the loader expands as `${params.<name>}`.
pub(crate) fn valid_param_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 32
        && bytes[0].is_ascii_lowercase()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

/// The parameter table a schedule may carry: at most 16 values, lower-case names, short values
/// without NUL. `Err` is the sentence the caller sees.
pub(crate) fn validate_params(params: &BTreeMap<String, String>) -> Result<(), String> {
    if params.len() > MAX_PARAMS {
        return Err(TOO_MANY_PARAMS.into());
    }
    for (name, value) in params {
        if !valid_param_name(name) {
            return Err(PARAM_NAMES.into());
        }
        if value.contains('\0') {
            return Err(PARAM_VALUE_NUL.into());
        }
        if value.chars().count() > MAX_PARAM_VALUE_CHARS {
            return Err(PARAM_VALUE_TOO_LONG.into());
        }
    }
    Ok(())
}

/// The most parameters one notebook task may pass to papermill — the CRD's
/// `maxProperties` for `config.params`.
pub(crate) const MAX_NOTEBOOK_PARAMS: usize = 32;
/// The longest one notebook parameter value may be, in characters.
pub(crate) const MAX_NOTEBOOK_PARAM_VALUE_CHARS: usize = 256;
/// The longest the `params` JSON object string may be — the CRD's CEL limit.
pub(crate) const MAX_NOTEBOOK_PARAMS_JSON_CHARS: usize = 4096;
/// The longest a python task's `config.params` JSON object string may be — the CRD's CEL limit.
pub(crate) const MAX_PYTHON_PARAMS_JSON_CHARS: usize = 4096;

pub(crate) const NOTEBOOK_NAME_RULE: &str = "the notebook name is a .ipynb file name (letters, digits, \
                                  dots, dashes, underscores and spaces)";
pub(crate) const PYTHON_NAME_RULE: &str = "a python task names a .py file: a letter or digit, then \
                                letters, digits, dots, dashes, underscores and spaces, \
                                ending in .py";
pub(crate) const PYTHON_NEEDS_VERSION: &str =
    "a python task needs config.objectVersion (the published version)";
pub(crate) const PYTHON_PARAMS_TOO_LONG: &str = "the python parameters are too long";
pub(crate) const NOTEBOOK_PARAM_NAMES: &str = "parameter names are letters, digits and underscores";
pub(crate) const NOTEBOOK_TOO_MANY_PARAMS: &str = "at most 32 parameters";
pub(crate) const NOTEBOOK_PARAM_VALUE: &str = "a parameter value is at most 256 characters";
pub(crate) const NOTEBOOK_PARAMS_TOO_LONG: &str = "the parameters are too long";
pub(crate) const CONNECTION_RULE: &str = "a connection name is 1 to 40 lower-case letters, digits and \
                               dashes, starting and ending with a letter or digit";

/// `^[A-Za-z_][A-Za-z0-9_]{0,63}$`: the parameter names papermill binds. Notebook names are
/// valid under the publish route's rule, so a schedule can only name a notebook a publish
/// accepts (`notebooks::valid_name`, the CRD's own regular expression).
pub(crate) fn valid_notebook_param_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

/// The notebook a schedule pins, checked the way the CRD and the loader check it. `Err` is the
/// sentence the caller sees; `Ok` is the `config.params` JSON text, keys sorted by
/// [`BTreeMap`], which is what the task carries.
pub(crate) fn validate_notebook(notebook: &NotebookRequest) -> Result<String, String> {
    if !notebooks::valid_name(&notebook.name) {
        return Err(NOTEBOOK_NAME_RULE.into());
    }
    if notebook.params.len() > MAX_NOTEBOOK_PARAMS {
        return Err(NOTEBOOK_TOO_MANY_PARAMS.into());
    }
    for (name, value) in &notebook.params {
        if !valid_notebook_param_name(name) {
            return Err(NOTEBOOK_PARAM_NAMES.into());
        }
        // The one sentence covers both: a value that would not fit papermill's call.
        if value.chars().count() > MAX_NOTEBOOK_PARAM_VALUE_CHARS || value.contains('\0') {
            return Err(NOTEBOOK_PARAM_VALUE.into());
        }
    }
    let params = serde_json::to_string(&notebook.params)
        .map_err(|_| NOTEBOOK_PARAMS_TOO_LONG.to_string())?;
    if params.chars().count() > MAX_NOTEBOOK_PARAMS_JSON_CHARS {
        return Err(NOTEBOOK_PARAMS_TOO_LONG.into());
    }
    if let Some(connection) = &notebook.connection
        && !connection_ok(connection)
    {
        return Err(CONNECTION_RULE.into());
    }
    Ok(params)
}

/// `^[A-Za-z0-9][A-Za-z0-9._ -]{0,127}\.py$`, without a regex dependency — the CRD's rule.
pub(crate) fn valid_python_name(name: &str) -> bool {
    let Some(stem) = name.strip_suffix(".py") else {
        return false;
    };
    if stem.is_empty() || stem.len() > 128 {
        return false;
    }
    let mut chars = stem.chars();
    if !chars.next().is_some_and(|c| c.is_ascii_alphanumeric()) {
        return false;
    }
    stem.chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ' ' | '-'))
}

/// The file, version and parameter JSON of a `python` task, or the sentence the caller sees.
pub(crate) fn python_config(request: &PythonRequest) -> Result<(String, String, String), String> {
    if !valid_python_name(&request.file) {
        return Err(PYTHON_NAME_RULE.into());
    }
    if request.object_version.is_empty()
        || request.object_version.len() > 128
        || request.object_version.chars().any(char::is_whitespace)
    {
        return Err(PYTHON_NEEDS_VERSION.into());
    }
    let params =
        serde_json::to_string(&request.params).map_err(|_| PYTHON_PARAMS_TOO_LONG.to_string())?;
    if params.chars().count() > MAX_PYTHON_PARAMS_JSON_CHARS {
        return Err(PYTHON_PARAMS_TOO_LONG.into());
    }
    Ok((request.file.clone(), request.object_version.clone(), params))
}

/// `ghcr.io/stardelt/agent` by tag, by digest or both — the CRD's rule and `AgentPod`'s.
pub(crate) fn agent_image_ok(image: &str) -> bool {
    const REPOSITORY: &str = "ghcr.io/stardelt/agent";
    let Some(rest) = image.strip_prefix(REPOSITORY) else {
        return false;
    };
    let (tag, digest) = match rest.split_once('@') {
        Some((tag, digest)) => (tag, Some(digest)),
        None => (rest, None),
    };
    if let Some(digest) = digest {
        let Some(hex) = digest.strip_prefix("sha256:") else {
            return false;
        };
        let lower_hex = hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !lower_hex {
            return false;
        }
    }
    if tag.is_empty() {
        return digest.is_some();
    }
    let Some(tag) = tag.strip_prefix(':') else {
        return false;
    };
    let bytes = tag.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && (bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// A `ModelEndpoint` name: 1 to 63 bytes, lower-case letters, digits and dashes, starting and
/// ending with a letter or digit.
pub(crate) fn agent_model_ok(model: &str) -> bool {
    let bytes = model.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && (bytes[bytes.len() - 1].is_ascii_lowercase() || bytes[bytes.len() - 1].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// The default agent tools: `catalog`, `sql_read`, `sql_explain`, `pipeline_logs`, `propose`.
pub(crate) const AGENT_TOOLS: [&str; 5] = [
    "catalog",
    "sql_read",
    "sql_explain",
    "pipeline_logs",
    "propose",
];

/// The rules of an `agent` task (#26), with the same sentences as the CRD's `validate_agent_task`.
pub(crate) fn agent_config(agent: &AgentRequest) -> Result<AgentRequest, String> {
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
    if agent.model != "default" && !agent_model_ok(&agent.model) {
        return Err("an agent model is `default` or the name of a ModelEndpoint".to_string());
    }
    if agent.tools.len() > 16 {
        return Err("an agent task names at most 16 tools".to_string());
    }
    let mut seen = std::collections::BTreeSet::new();
    for tool in &agent.tools {
        if !AGENT_TOOLS.contains(&tool.as_str()) {
            return Err(format!("an agent task names an unknown tool `{tool}`"));
        }
        if !seen.insert(tool.as_str()) {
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
    Ok(agent.clone())
}

/// The CRD's rule for `tasks[].connection` (`crd.rs`: `^[a-z]([a-z0-9-]*[a-z0-9])?$`, ≤ 40).
pub(crate) fn connection_ok(name: &str) -> bool {
    (1..=40).contains(&name.len())
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .last()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// The `dbt` task (`#112`): the sentences of `demos/dags/stardelt_pipelines/plan.py`, verbatim,
/// so Nova refuses exactly what the loader refuses.
pub(crate) const DBT_NEEDS_PROJECT: &str =
    "a dbt task needs config.project (a directory under /opt/dbt/projects in the tool image)";
pub(crate) const DBT_NEEDS_SELECT: &str = "a dbt task needs exactly one of config.select (one dbt selector) \
                                and config.batches (a JSON array of 1 to 8 selectors, run in order)";
pub(crate) const DBT_BAD_THREADS: &str =
    "dbt threads must be a digit string from 1 to 16 (default `4`)";
pub(crate) const DBT_BAD_VARS: &str = "dbt vars must be a JSON object string of string values";
pub(crate) const DBT_PROJECT_PINS: &str = "dbt projectVersion and projectSha256 go together: the \
    archive's object version and its lower-case hex sha256 (64 characters)";

pub(crate) fn no_such_dbt_archive_message(group: &str) -> String {
    format!("that dbt project archive version does not exist in group {group}")
}
/// At most this many selectors in one `batches` chain (the loader's `MAX_DBT_BATCHES`).
pub(crate) const MAX_DBT_BATCHES: usize = 8;
/// At most this many dbt threads (the loader's `MAX_DBT_THREADS`).
pub(crate) const MAX_DBT_THREADS: u8 = 16;
/// The longest the `vars` JSON object string may be — the CRD's CEL limit for a `config` value.
pub(crate) const MAX_DBT_VARS_JSON_CHARS: usize = 4096;

/// The `quality` task (`#114`): the sentences of `demos/dags/stardelt_pipelines/plan.py`'s
/// `_quality_checks`, verbatim, so Nova refuses exactly what the loader refuses.
pub(crate) const MAX_QUALITY_CHECKS: usize = 50;
pub(crate) const MAX_CHECK_SQL_CHARS: usize = 20000;
pub(crate) const QUALITY_NEEDS_CHECKS: &str =
    "a quality task needs checks (a list of 1 to 50 SQL assertions)";
pub(crate) const QUALITY_CHECK_NEEDS_NAME: &str = "a check needs a name (1 to 63 letters, digits, dashes or \
                                        underscores, starting with a letter or a digit)";
pub(crate) const QUALITY_CHECK_NAME_TWICE: &str = "the check name is used twice";
pub(crate) const QUALITY_CHECK_NEEDS_SQL: &str =
    "a check's sql must be a non-empty string of at most 20000 characters";
pub(crate) const QUALITY_CHECK_BAD_SEVERITY: &str = "a check's severity must be error or warn";
pub(crate) const QUALITY_CHECK_AUDIT_TABLE: &str =
    "`${table}` needs `publish: wap` on the pipeline: it is the audit branch of a wap run";

/// The `dbt` task's `config` map as the resource stores it, checked the way `plan.py` checks it:
/// the project, exactly one of `select` and `batches`, the threads as a digit string, and the
/// `--vars` text. `Err` is the sentence the caller sees.
pub(crate) fn dbt_config(request: &DbtRequest) -> Result<BTreeMap<String, String>, String> {
    if !valid_dbt_project(&request.project) {
        return Err(DBT_NEEDS_PROJECT.into());
    }
    let mut config = BTreeMap::new();
    config.insert("project".to_string(), request.project.clone());
    match (request.select.as_deref(), request.batches.as_deref()) {
        (Some(select), None) => {
            if select.trim().is_empty() {
                return Err(DBT_NEEDS_SELECT.into());
            }
            config.insert("select".to_string(), select.to_string());
        }
        (None, Some(batches)) => {
            if batches.is_empty()
                || batches.len() > MAX_DBT_BATCHES
                || batches.iter().any(|select| select.trim().is_empty())
            {
                return Err(DBT_NEEDS_SELECT.into());
            }
            let batches =
                serde_json::to_string(batches).map_err(|_| DBT_NEEDS_SELECT.to_string())?;
            config.insert("batches".to_string(), batches);
        }
        _ => return Err(DBT_NEEDS_SELECT.into()),
    }
    let threads = request.threads.unwrap_or(4);
    if threads == 0 || threads > MAX_DBT_THREADS {
        return Err(DBT_BAD_THREADS.into());
    }
    config.insert("threads".to_string(), threads.to_string());
    if let Some(vars) = &request.vars {
        let vars = serde_json::to_string(vars).map_err(|_| DBT_BAD_VARS.to_string())?;
        if vars.chars().count() > MAX_DBT_VARS_JSON_CHARS {
            return Err(DBT_BAD_VARS.into());
        }
        config.insert("vars".to_string(), vars);
    }
    match (&request.project_version, &request.project_sha256) {
        (None, None) => {}
        (Some(version), Some(sha256)) => {
            if !notebooks::object_version_ok(version) || !valid_sha256(sha256) {
                return Err(DBT_PROJECT_PINS.into());
            }
            config.insert("projectVersion".to_string(), version.clone());
            config.insert("projectSha256".to_string(), sha256.clone());
        }
        _ => return Err(DBT_PROJECT_PINS.into()),
    }
    Ok(config)
}

/// `^[0-9a-f]{64}$`: the lower-case hex SHA-256 of a pinned dbt project archive.
pub(crate) fn valid_sha256(sha256: &str) -> bool {
    sha256.len() == 64
        && sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// The `delta-snapshot` task: the sentences of the CRD (and the loader), verbatim.
// The typed `DeltaSnapshotRequest` enforces the three keys before validation runs; these are the
// contract twins.
#[allow(dead_code)]
pub(crate) const DELTA_SNAPSHOT_NEEDS_CONFIG: &str = "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)";
#[allow(dead_code)]
pub(crate) const DELTA_SNAPSHOT_ONLY_KEYS: &str =
    "a delta-snapshot task accepts only config.source, config.target and config.targetLocation";
pub(crate) const DELTA_SNAPSHOT_BAD_LOCATION: &str = "delta-snapshot config.source and config.targetLocation must be s3://<bucket>/<prefix> locations";
pub(crate) const DELTA_SNAPSHOT_BAD_TARGET: &str =
    "delta-snapshot config.target must be <catalog>.<namespace>.<table>";
pub(crate) const DELTA_SNAPSHOT_SHARED_LOCATION: &str = "delta-snapshot config.targetLocation must be a separate empty location, not the source, inside it or above it";

/// `s3://<bucket>/<prefix>`: bucket 3 to 63 chars `[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]`,
/// then `/` and a non-empty prefix of at most 440 chars with no whitespace or control char.
pub(crate) fn valid_s3_location(value: &str) -> bool {
    if value.chars().count() > 512 {
        return false;
    }
    let Some(rest) = value.strip_prefix("s3://") else {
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
pub(crate) fn valid_snapshot_target(value: &str) -> bool {
    value.chars().count() <= 400
        && value.split('.').count() == 3
        && value.split('.').all(|part| {
            !part.is_empty()
                && !part
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || c == '.')
        })
}

/// Whether two s3 locations are the same, one inside the other, or one above the other:
/// compare after stripping one trailing `/`, and a prefix counts only at a `/` boundary.
pub(crate) fn s3_locations_overlap(a: &str, b: &str) -> bool {
    fn nested(above: &str, below: &str) -> bool {
        below
            .strip_prefix(above)
            .is_some_and(|rest| rest.starts_with('/'))
    }
    let a = a.strip_suffix('/').unwrap_or(a);
    let b = b.strip_suffix('/').unwrap_or(b);
    a == b || nested(a, b) || nested(b, a)
}

/// A `delta-snapshot` or `delta-copy` task's `config` map as the resource stores it, checked the
/// way the CRD and the loader check it, with the sentences of `word`. `Err` is the sentence the
/// caller sees.
pub(crate) fn delta_task_config(
    word: &str,
    source: &str,
    target: &str,
    target_location: &str,
) -> Result<BTreeMap<String, String>, String> {
    let (bad_location, bad_target, shared_location) = if word == "delta-snapshot" {
        (
            DELTA_SNAPSHOT_BAD_LOCATION.to_string(),
            DELTA_SNAPSHOT_BAD_TARGET.to_string(),
            DELTA_SNAPSHOT_SHARED_LOCATION.to_string(),
        )
    } else {
        (
            format!(
                "{word} config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
            ),
            format!("{word} config.target must be <catalog>.<namespace>.<table>"),
            format!(
                "{word} config.targetLocation must be a separate empty location, not the source, inside it or above it"
            ),
        )
    };
    if !valid_s3_location(source) {
        return Err(bad_location);
    }
    if !valid_snapshot_target(target) {
        return Err(bad_target);
    }
    if !valid_s3_location(target_location) {
        return Err(bad_location);
    }
    if s3_locations_overlap(source, target_location) {
        return Err(shared_location);
    }
    Ok(BTreeMap::from([
        ("source".to_string(), source.to_string()),
        ("target".to_string(), target.to_string()),
        ("targetLocation".to_string(), target_location.to_string()),
    ]))
}

/// The `delta-snapshot` task's `config` map as the resource stores it.
pub(crate) fn delta_snapshot_config(
    request: &DeltaSnapshotRequest,
) -> Result<BTreeMap<String, String>, String> {
    delta_task_config(
        "delta-snapshot",
        &request.source,
        &request.target,
        &request.target_location,
    )
}

/// The `delta-copy` task's `config` map as the resource stores it.
pub(crate) fn delta_copy_config(
    request: &DeltaCopyRequest,
) -> Result<BTreeMap<String, String>, String> {
    delta_task_config(
        "delta-copy",
        &request.source,
        &request.target,
        &request.target_location,
    )
}

/// The `quality` task's `severity` values the loader accepts (`plan.py`'s `SEVERITIES`).
pub(crate) const QUALITY_SEVERITIES: [&str; 2] = ["error", "warn"];

/// `^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$`: the loader's `_CHECK_NAME`.
pub(crate) fn valid_check_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'-' || *b == b'_')
}

/// One SQL assertion of a `quality` task as the resource stores it: the severity is resolved
/// (`"error"` when the request gave none).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QualityCheck {
    name: String,
    sql: String,
    severity: String,
}

/// The `quality` task's checks, checked the way `plan.py`'s `_quality_checks` checks them: 1 to
/// 50 assertions, a unique loader-shaped name each, non-empty SQL, with `${table}` only when the
/// pipeline has `publish: wap` or `publish: proposal` (the audit branch), and `error` or `warn`.
/// `Err` is the sentence the caller sees.
pub(crate) fn quality_config(
    request: &QualityRequest,
    publish: Option<Publish>,
) -> Result<Vec<QualityCheck>, String> {
    if request.checks.is_empty() || request.checks.len() > MAX_QUALITY_CHECKS {
        return Err(QUALITY_NEEDS_CHECKS.into());
    }
    let mut checks: Vec<QualityCheck> = Vec::with_capacity(request.checks.len());
    for check in &request.checks {
        if !valid_check_name(&check.name) {
            return Err(QUALITY_CHECK_NEEDS_NAME.into());
        }
        if checks.iter().any(|done| done.name == check.name) {
            return Err(QUALITY_CHECK_NAME_TWICE.into());
        }
        if check.sql.is_empty() || check.sql.chars().count() > MAX_CHECK_SQL_CHARS {
            return Err(QUALITY_CHECK_NEEDS_SQL.into());
        }
        if check.sql.contains("${table}")
            && !matches!(publish, Some(Publish::Wap | Publish::Proposal))
        {
            return Err(QUALITY_CHECK_AUDIT_TABLE.into());
        }
        let severity = match check.severity.as_deref() {
            None => "error",
            Some(severity) if QUALITY_SEVERITIES.contains(&severity) => severity,
            Some(_) => return Err(QUALITY_CHECK_BAD_SEVERITY.into()),
        };
        checks.push(QualityCheck {
            name: check.name.clone(),
            sql: check.sql.clone(),
            severity: severity.to_string(),
        });
    }
    Ok(checks)
}

/// `^[A-Za-z0-9][A-Za-z0-9._/-]{1,127}$`: the CRD's `project` pattern with its 128-character
/// limit, plus the segments a bundle directory may not carry.
pub(crate) const SPARK_PROJECT_MAX_CHARS: usize = 128;
pub(crate) const SPARK_NEEDS_PROJECT: &str =
    "a spark-pipeline task needs project (the bundle directory with spark-pipeline.yml)";
pub(crate) const SPARK_PROJECT_RULE: &str =
    "project must be a relative directory inside the bundle";
pub(crate) const SPARK_BAD_REFRESH: &str = "refresh must be incremental or full";
pub(crate) const SPARK_BAD_FULL_REFRESH: &str =
    "fullRefresh is 1 to 32 dataset names of 1 to 128 characters";
pub(crate) const SPARK_REFRESH_TWICE: &str =
    "a spark-pipeline task sets refresh: full or fullRefresh, not both";

pub(crate) const SPARK_NEEDS_GRAPH_FILE: &str =
    "a spark-pipeline task's files must hold spark-pipeline.yml at the project root";
pub(crate) const SPARK_TOO_MANY_FILES: &str = "a spark-pipeline graph is at most 64 files";
pub(crate) const SPARK_BAD_FILE_PATH: &str =
    "a graph file path is relative to the project directory";
pub(crate) const SPARK_GRAPH_TOO_LARGE: &str = "a spark-pipeline graph is at most 256 KiB";
/// At most this many files one graph carries (the CRD's `files` `maxProperties`).
pub(crate) const MAX_GRAPH_FILES: usize = 64;
/// The longest one graph file may be (the CRD's file `maxLength`).
pub(crate) const MAX_GRAPH_FILE_BYTES: usize = 65536;
/// The largest one graph may be over all its files; the CRD caps the count and each file, the
/// sum is checked here and by the loader.
pub(crate) const MAX_GRAPH_BYTES: usize = 262144;
/// At most this many datasets a full refresh rebuilds (the CRD's `fullRefresh` `maxItems`).
pub(crate) const MAX_FULL_REFRESH: usize = 32;
/// The longest one dataset name of `fullRefresh` may be (the CRD's item `maxLength`).
pub(crate) const MAX_FULL_REFRESH_NAME_CHARS: usize = 128;

/// A `spark-pipeline` task's fields checked the way the CRD checks them (#80): a relative
/// directory inside the bundle, `incremental` or `full`, and 1 to 32 dataset names — never
/// `refresh: full` together with a `fullRefresh`. `Err` is the sentence the caller sees.
pub(crate) fn spark_pipeline_config(
    request: &SparkPipelineRequest,
) -> Result<SparkPipelineShape, String> {
    let project = request.project.as_str();
    if project.is_empty() {
        return Err(SPARK_NEEDS_PROJECT.into());
    }
    let chars: Vec<char> = project.chars().collect();
    if chars.len() < 2
        || chars.len() > SPARK_PROJECT_MAX_CHARS
        || !chars[0].is_ascii_alphanumeric()
        || !chars
            .iter()
            .all(|c| c.is_ascii_alphanumeric() || matches!(*c, '.' | '_' | '/' | '-'))
        || project.ends_with('/')
        || project
            .split('/')
            .any(|part| part == ".." || part == ".git")
    {
        return Err(SPARK_PROJECT_RULE.into());
    }
    if let Some(refresh) = &request.refresh
        && !matches!(refresh.as_str(), "incremental" | "full")
    {
        return Err(SPARK_BAD_REFRESH.into());
    }
    let full_refresh = request.full_refresh.clone().unwrap_or_default();
    if !full_refresh.is_empty() {
        if full_refresh.len() > MAX_FULL_REFRESH
            || full_refresh.iter().any(|name| {
                name.is_empty()
                    || name.chars().count() > MAX_FULL_REFRESH_NAME_CHARS
                    || name.chars().any(char::is_whitespace)
            })
        {
            return Err(SPARK_BAD_FULL_REFRESH.into());
        }
        if request.refresh.as_deref() == Some("full") {
            return Err(SPARK_REFRESH_TWICE.into());
        }
    }
    if !request.files.is_empty() {
        if request.files.len() > MAX_GRAPH_FILES {
            return Err(SPARK_TOO_MANY_FILES.into());
        }
        if !request.files.contains_key("spark-pipeline.yml") {
            return Err(SPARK_NEEDS_GRAPH_FILE.into());
        }
        let mut total = 0usize;
        for (path, text) in &request.files {
            if !graph_file_path_ok(path) {
                return Err(SPARK_BAD_FILE_PATH.into());
            }
            if text.len() > MAX_GRAPH_FILE_BYTES {
                return Err(SPARK_GRAPH_TOO_LARGE.into());
            }
            total += text.len();
        }
        if total > MAX_GRAPH_BYTES {
            return Err(SPARK_GRAPH_TOO_LARGE.into());
        }
    }
    Ok(SparkPipelineShape {
        project: project.to_string(),
        refresh: request.refresh.clone(),
        full_refresh,
        files: request.files.clone(),
    })
}

/// The graph's own `spark-pipeline.yml`, checked the way `plan.py::_spark_pipeline_config`
/// checks it (#80): the three keys stardelt owns, the `libraries` glob form, and the catalog
/// block the Connect session needs. `None` means it is a graph the loader accepts.
pub(crate) fn spark_graph_problems(
    files: &BTreeMap<String, String>,
    writes: &[String],
) -> Option<String> {
    let text = files.get("spark-pipeline.yml")?;
    let document: serde_yaml::Value = match serde_yaml::from_str(text) {
        Ok(document) => document,
        Err(error) => {
            return Some(format!(
                "spark-pipeline.yml is not YAML: {}",
                error.to_string().lines().next().unwrap_or("")
            ));
        }
    };
    let Some(map) = document.as_mapping() else {
        return Some("spark-pipeline.yml is not a YAML map".into());
    };
    // `serde_yaml::Mapping::get`/`contains_key` take `str` (its `Index` impl) — never `&Value`.
    if ["catalog", "database", "storage"]
        .iter()
        .any(|key| map.contains_key(*key))
    {
        return Some(
            "spark-pipeline.yml must not set catalog, database or storage — the task's writes \
             and the group's bucket set them at run time (#80)"
                .into(),
        );
    }
    if let Some(libraries) = map.get("libraries") {
        let Some(list) = libraries.as_sequence().filter(|list| !list.is_empty()) else {
            return Some("spark-pipeline.yml libraries must be a list of glob entries".into());
        };
        for entry in list {
            let include = entry
                .as_mapping()
                .and_then(|entry| entry.get("glob"))
                .and_then(serde_yaml::Value::as_mapping)
                .and_then(|glob| glob.get("include"))
                .and_then(serde_yaml::Value::as_str)
                .filter(|include| !include.is_empty());
            let Some(include) = include else {
                return Some(
                    "spark-pipeline.yml libraries entries need glob.include: <path or pattern>"
                        .into(),
                );
            };
            let folder = include.ends_with("/**")
                && include.matches('*').count() == 2
                && include.len() > "/**".len();
            if !folder && (include.contains('*') || include.ends_with('/')) {
                return Some(format!(
                    "spark-pipeline.yml libraries glob.include must be a file path or a folder \
                     ending in /**: {include}"
                ));
            }
        }
    }
    let catalog = writes
        .first()
        .and_then(|table| table.split('.').next())
        .unwrap_or_default();
    let block = format!("spark.sql.catalog.{catalog}.type");
    let known = map
        .get("configuration")
        .and_then(serde_yaml::Value::as_mapping)
        .is_some_and(|configuration| configuration.contains_key(block.as_str()));
    if !known {
        return Some(format!(
            "catalog `{catalog}` has no `{block}` under `configuration:` — the Connect session \
             would not know the catalog"
        ));
    }
    None
}

/// A graph file's path is relative to the project directory: segments of letters, digits, `.`,
/// `_` and `-`, the first character a letter or digit, and no `..` segment.
pub(crate) fn graph_file_path_ok(path: &str) -> bool {
    let mut chars = path.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '/' | '-'))
        && !path.split('/').any(|part| part == "..")
}
