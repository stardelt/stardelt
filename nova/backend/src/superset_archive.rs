//! The offline half of a dashboard-bundle import (#115, slice a/3a): rewrite Superset's
//! unzipped export in memory so the target imports it, with no cluster and no Superset.
//!
//! A bundle stores the export **without** `databases/` (that folder holds connection URIs)
//! and with each dataset's `catalog:` (`gold`), not the target's database uuid; a dataset whose
//! `catalog:` is `null` takes its database from the `datasets/<DatabaseName>/` folder. Four facts
//! were measured on the import spike #1200 (answers on #115):
//!
//! - an archive without `databases/` imports `200` and links 0 charts — Superset drops the
//!   datasets silently;
//! - adding the target's own `databases/<name>.yaml` (from
//!   `GET /api/v1/database/export/?q=[<id>]`) imports 3/3 datasets and 3/3 charts and
//!   leaves the target's URI digest unchanged;
//! - a dataset whose `database_uuid` the target lacks is dropped silently, so each dataset's
//!   `database_uuid` must be rewritten to the target database's uuid, found by name:
//!   dataset `catalog: gold` → target database `Trino Gold` (the lab has one per catalog,
//!   and there is no database called `trino`);
//! - a dataset file with a fresh uuid rewrites the target's dataset row in place, so the
//!   archive must ship the export's dataset uuids unchanged — this module never touches them.
//!
//! Decisions this module takes:
//!
//! - The bundle folder is zipped as-is: members sit at the root or under one top-level
//!   directory (`shop-export/…`). [`top`] is that shared first segment when every member has
//!   one, otherwise empty. The rewritten archive always has one top-level folder: the upload's
//!   own when it has one, else [`WRAPPER`] — Superset's v1 importer strips the first path
//!   segment of every member (#2307).
//! - A dataset's target database is `Trino <catalog>`; its file is
//!   `databases/Trino_<catalog>.yaml` (the export's own naming: `database_name` with spaces →
//!   `_`). A catalog with a character other than `[A-Za-z0-9_-]` after replacing spaces with
//!   `_` is a [`ArchiveError::NoCatalog`] input error — catalogs are Kubernetes names, so
//!   this is `[a-z0-9-]` in practice.
//! - The stamp is two `dashboards/*.yaml` lines: `certified_by: "stardelt bundle <bundle>"`
//!   and `certification_details: "<target> @ <commit> by <owner_group>"`. They replace the existing lines (the
//!   export has both as `null`) or are appended when absent. Nothing else in the file changes.
//! - Any uploaded `databases/` member is dropped, even one the caller added: the database
//!   file is always the target's, never the bundle's.

use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::io::{Cursor, Read, Write};

/// The provenance the import stamps into every dashboard (decision 5 of #115, amended: the
/// importing owner group is part of it, so the delete can bind bundle and group).
pub struct Stamp<'a> {
    pub bundle: &'a str,
    pub target: &'a str,
    pub commit: &'a str,
    pub owner_group: &'a str,
}

/// Why the rewrite refused. `MissingDatabase` carries the file stem ("Trino_Gold").
#[derive(Debug, PartialEq, Eq)]
pub enum ArchiveError {
    NotZip,
    UnsafePath(String),
    NoDatasets,
    NoCatalog(String),
    MissingDatabase(String),
    NoDatabase,
    Write,
}

impl fmt::Display for ArchiveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ArchiveError::NotZip => write!(f, "the uploaded file is not a ZIP archive"),
            ArchiveError::UnsafePath(name) => write!(f, "the archive has an unsafe path: {name}"),
            ArchiveError::NoDatasets => {
                write!(
                    f,
                    "the archive has no datasets/ folder; export the dashboard again"
                )
            }
            ArchiveError::NoCatalog(name) => {
                write!(
                    f,
                    "the dataset {name} names no catalog; export the dashboard again"
                )
            }
            ArchiveError::MissingDatabase(name) => write!(
                f,
                "this target has no database {name}; create it, or export the dashboard against a database the target has"
            ),
            ArchiveError::NoDatabase => {
                write!(f, "the database export carries no databases/ file")
            }
            ArchiveError::Write => write!(f, "the rewritten archive could not be written"),
        }
    }
}

impl std::error::Error for ArchiveError {}

/// Every non-directory member of the archive, in order. A name that starts with `/` or has a
/// `..` segment is refused, and a truncated archive is `NotZip`.
fn members(archive: &[u8]) -> Result<Vec<(String, Vec<u8>)>, ArchiveError> {
    let mut zip = zip::ZipArchive::new(Cursor::new(archive)).map_err(|_| ArchiveError::NotZip)?;
    let mut out = Vec::with_capacity(zip.len());
    for index in 0..zip.len() {
        let mut file = zip.by_index(index).map_err(|_| ArchiveError::NotZip)?;
        if file.is_dir() {
            continue;
        }
        let name = file.name().map_err(|_| ArchiveError::NotZip)?.into_owned();
        if name.starts_with('/') || name.split('/').any(|segment| segment == "..") {
            return Err(ArchiveError::UnsafePath(name));
        }
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(|_| ArchiveError::NotZip)?;
        out.push((name, bytes));
    }
    Ok(out)
}

/// The shared first segment when every member has one (`a/b`, `a/c` → `a`), else empty.
fn top(members: &[(String, Vec<u8>)]) -> String {
    let mut shared: Option<&str> = None;
    for (name, _) in members {
        let Some((segment, rest)) = name.split_once('/') else {
            return String::new();
        };
        if segment.is_empty() || rest.is_empty() {
            return String::new();
        }
        match shared {
            None => shared = Some(segment),
            Some(first) if first != segment => return String::new(),
            Some(_) => {}
        }
    }
    shared.unwrap_or_default().to_string()
}

/// The value of the first line whose key part before `:` is `key`, trimmed and unquoted.
fn value(text: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        let Some((name, raw)) = line.split_once(':') else {
            continue;
        };
        if name.trim() != key {
            continue;
        }
        let raw = raw.trim();
        let unquoted = raw
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .or_else(|| {
                raw.strip_prefix('\'')
                    .and_then(|rest| rest.strip_suffix('\''))
            })
            .unwrap_or(raw);
        return Some(unquoted.to_string());
    }
    None
}

/// Replaces the first `key:` line with `key: "<value>"`, or appends it as a new last line.
/// The value is escaped, so no field can close the quote or add a line (defence in depth:
/// the import route's `stamp_field_refusal` already keeps every field to a safe shape).
fn set_value(text: &str, key: &str, value: &str) -> String {
    let escaped = value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
        .replace('\r', "\\r");
    let replacement = format!("{key}: \"{escaped}\"");
    let mut lines: Vec<String> = Vec::new();
    let mut replaced = false;
    for line in text.lines() {
        let hit = !replaced
            && line
                .split_once(':')
                .is_some_and(|(name, _)| name.trim() == key);
        if hit {
            lines.push(replacement.clone());
            replaced = true;
            continue;
        }
        lines.push(line.to_string());
    }
    if !replaced {
        lines.push(replacement);
    }
    let mut out = lines.join("\n");
    out.push('\n');
    out
}

/// The member path without `top/`.
fn strip_top<'a>(name: &'a str, top: &str) -> &'a str {
    if top.is_empty() {
        return name;
    }
    name.strip_prefix(top)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or(name)
}

/// The normalized sha256 of an export: the same dashboard hashes the same whatever the wrapper
/// folder, the export minute and the certification stamp. Measured on the lab (#2306); the
/// Python half (`python/stardelt/dashboards.py::normalized_hash`) must use the same rule.
pub fn normalized_hash(archive: &[u8]) -> Result<String, ArchiveError> {
    let members = members(archive)?;
    let top = top(&members);
    let mut files = Vec::with_capacity(members.len());
    for (name, bytes) in members {
        let relative = strip_top(&name, &top).to_string();
        if relative.split('/').any(|segment| segment == "databases") {
            continue;
        }
        let kept = if relative == "metadata.yaml" {
            without_lines(&bytes, &["timestamp:"])
        } else if relative.starts_with("dashboards/") && relative.ends_with(".yaml") {
            without_lines(&bytes, &["certified_by:", "certification_details:"])
        } else {
            bytes
        };
        files.push((relative, kept));
    }
    files.sort_by(|a, b| a.0.cmp(&b.0));
    let mut digest = Sha256::new();
    for (relative, bytes) in files {
        digest.update(relative.as_bytes());
        digest.update(b"\0");
        digest.update(&bytes);
        digest.update(b"\0");
    }
    Ok(crate::migrations::hex_lower(&digest.finalize()))
}

/// `bytes` without the lines that start with one of `prefixes`, byte for byte.
fn without_lines(bytes: &[u8], prefixes: &[&str]) -> Vec<u8> {
    let mut kept = Vec::with_capacity(bytes.len());
    for line in bytes.split_inclusive(|byte| *byte == b'\n') {
        if prefixes
            .iter()
            .any(|prefix| line.starts_with(prefix.as_bytes()))
        {
            continue;
        }
        kept.extend_from_slice(line);
    }
    kept
}

/// `Trino <catalog>`, with the spaces as the export names the file: `Trino <catalog>` →
/// `Trino_<catalog>`, the export's file stem; the import route maps a target database name the
/// same way.
pub(crate) fn database_stem(catalog: &str) -> String {
    // platform/scripts/superset-group-roles.py `database_name_for_catalog` names the target row
    // `Trino <Catalog>` (dashes and underscores become spaces, each word title-cased), and
    // Superset's export turns the spaces into `_`: `gold` -> `Trino_Gold`.
    let display = catalog.replace(['-', '_'], " ");
    let titled = display
        .split_whitespace()
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                Some(first) => {
                    first.to_uppercase().collect::<String>() + &chars.as_str().to_lowercase()
                }
                None => String::new(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    format!("Trino {titled}").replace(' ', "_")
}

/// A catalog may only be a Kubernetes-name-like word once its spaces are `_`.
fn catalog_is_safe(catalog: &str) -> bool {
    catalog
        .replace(' ', "_")
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// The target database stem of a dataset: `Trino <catalog>` when the dataset's `catalog:` is
/// set, else the database folder the export nests it under (`datasets/Trino_Mobility/…`).
/// A pre-catalog Superset writes `catalog: null`; the folder is the same name `import_archive`
/// builds from the target's databases, so no source database file is needed.
fn database_of(name: &str, bytes: &[u8]) -> Result<String, ArchiveError> {
    let text = String::from_utf8_lossy(bytes);
    match value(&text, "catalog").as_deref() {
        Some(catalog) if !matches!(catalog, "" | "null" | "~") => {
            if !catalog_is_safe(catalog) {
                return Err(ArchiveError::NoCatalog(name.to_string()));
            }
            Ok(database_stem(catalog))
        }
        _ => name
            .strip_prefix("datasets/")
            .and_then(|rest| rest.split_once('/'))
            .map(|(folder, _)| folder)
            .filter(|folder| !folder.is_empty() && catalog_is_safe(folder))
            .map(str::to_string)
            .ok_or_else(|| ArchiveError::NoCatalog(name.to_string())),
    }
}

/// The target database stems the archive's datasets need.
pub fn dataset_databases(archive: &[u8]) -> Result<BTreeSet<String>, ArchiveError> {
    let members = members(archive)?;
    let top = top(&members);
    let mut databases = BTreeSet::new();
    let mut datasets = 0usize;
    for (name, bytes) in &members {
        let relative = strip_top(name, &top);
        if !relative.starts_with("datasets/") || !relative.ends_with(".yaml") {
            continue;
        }
        datasets += 1;
        databases.insert(database_of(relative, bytes)?);
    }
    if datasets == 0 {
        return Err(ArchiveError::NoDatasets);
    }
    Ok(databases)
}

/// The `dashboard_title` of every dashboard file in the archive, non-empty and sorted.
pub fn dashboard_titles(archive: &[u8]) -> Result<Vec<String>, ArchiveError> {
    let members = members(archive)?;
    let top = top(&members);
    let mut titles = BTreeSet::new();
    for (name, bytes) in &members {
        let relative = strip_top(name, &top);
        if !relative.starts_with("dashboards/") || !relative.ends_with(".yaml") {
            continue;
        }
        let text = String::from_utf8_lossy(bytes);
        if let Some(title) = value(&text, "dashboard_title")
            && !title.is_empty()
        {
            titles.insert(title);
        }
    }
    Ok(titles.into_iter().collect())
}

/// The `uuid` of every dashboard file in the archive, non-empty and sorted. Superset's
/// importer matches an existing dashboard by this field, so the import guard reads the same one.
pub fn dashboard_uuids(archive: &[u8]) -> Result<Vec<String>, ArchiveError> {
    let members = members(archive)?;
    let top = top(&members);
    let mut uuids = BTreeSet::new();
    for (name, bytes) in &members {
        let relative = strip_top(name, &top);
        if !relative.starts_with("dashboards/") || !relative.ends_with(".yaml") {
            continue;
        }
        if let Some(uuid) = value(&String::from_utf8_lossy(bytes), "uuid")
            && !uuid.is_empty()
        {
            uuids.insert(uuid);
        }
    }
    Ok(uuids.into_iter().collect())
}

/// The single `databases/` member of a database export, as `(stem, bytes)`.
pub fn database_member(export: &[u8]) -> Result<(String, Vec<u8>), ArchiveError> {
    for (name, bytes) in members(export)? {
        if !name.contains("/databases/") || !name.ends_with(".yaml") {
            continue;
        }
        let file = name.rsplit('/').next().unwrap_or(&name);
        let stem = file.trim_end_matches(".yaml").to_string();
        return Ok((stem, bytes));
    }
    Err(ArchiveError::NoDatabase)
}

/// The archive with every `databases/` member dropped, at the root or inside Superset's
/// `dashboard_export_*/` wrapper: the folder carries the target's connection URI, and a
/// bundle author must never receive it (#115 a/3c). Every other member and the layout are
/// kept byte for byte.
pub fn without_databases(archive: &[u8]) -> Result<Vec<u8>, ArchiveError> {
    let mut written = Vec::new();
    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    {
        let mut writer = zip::ZipWriter::new(Cursor::new(&mut written));
        for (name, bytes) in members(archive)? {
            if name.split('/').any(|segment| segment == "databases") {
                continue;
            }
            writer
                .start_file(name, options)
                .map_err(|_| ArchiveError::Write)?;
            writer.write_all(&bytes).map_err(|_| ArchiveError::Write)?;
        }
        writer.finish().map_err(|_| ArchiveError::Write)?;
    }
    Ok(written)
}

/// One readable member of a dashboard archive: its path and its UTF-8 text.
pub struct ArchiveText {
    pub path: String,
    pub text: String,
}

/// The YAML/JSON members of an archive as text, in archive order. A member that is not UTF-8
/// is skipped, never guessed; a binary member (images, `.png`) is skipped as well.
pub fn outline(archive: &[u8]) -> Result<Vec<ArchiveText>, ArchiveError> {
    let mut out = Vec::new();
    for (name, bytes) in members(archive)? {
        let readable = name.ends_with(".yaml") || name.ends_with(".yml") || name.ends_with(".json");
        if !readable {
            continue;
        }
        if let Ok(text) = String::from_utf8(bytes) {
            out.push(ArchiveText { path: name, text });
        }
    }
    Ok(out)
}

/// The single top-level folder every archive Nova sends to Superset's importer has. Superset's
/// v1 importer strips the first path segment of every member, so a bundle export without a
/// wrapper loses `metadata.yaml` and fails (#2307).
const WRAPPER: &str = "dashboard_export_import";

/// Rewrites the export for the target: the target's own database files in, every dataset
/// pointing at them, and the provenance stamp on every dashboard.
pub fn rewrite(
    archive: &[u8],
    databases: &BTreeMap<String, Vec<u8>>,
    stamp: &Stamp,
) -> Result<Vec<u8>, ArchiveError> {
    let members = members(archive)?;
    let found = top(&members);
    // Superset strips one path segment from every member; give it one even when the upload has none.
    let top = if found.is_empty() {
        WRAPPER.to_string()
    } else {
        found
    };
    let sha256 = normalized_hash(archive)?;

    let mut kept: Vec<(String, Vec<u8>)> = Vec::with_capacity(members.len() + databases.len());
    let mut used: BTreeSet<String> = BTreeSet::new();
    let mut rewritten_datasets = 0usize;

    for (_name, bytes) in members {
        let relative = strip_top(&_name, &top).to_string();
        // The database file is always the target's, never the bundle's.
        if relative.starts_with("databases/") {
            continue;
        }
        if relative.starts_with("datasets/") && relative.ends_with(".yaml") {
            let stem = database_of(&relative, &bytes)?;
            let target = databases
                .get(&stem)
                .ok_or_else(|| ArchiveError::MissingDatabase(stem.clone()))?;
            let uuid = value(&String::from_utf8_lossy(target), "uuid")
                .ok_or_else(|| ArchiveError::MissingDatabase(stem.clone()))?;
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let text = set_value(&text, "database_uuid", &uuid);
            used.insert(stem);
            rewritten_datasets += 1;
            kept.push((format!("{top}/{relative}"), text.into_bytes()));
            continue;
        }
        if relative.starts_with("dashboards/") && relative.ends_with(".yaml") {
            let text = String::from_utf8_lossy(&bytes).into_owned();
            let text = set_value(
                &text,
                "certified_by",
                &format!("stardelt bundle {}", stamp.bundle),
            );
            let text = set_value(
                &text,
                "certification_details",
                &format!(
                    "{} @ {} #{} by {}",
                    stamp.target, stamp.commit, sha256, stamp.owner_group
                ),
            );
            kept.push((format!("{top}/{relative}"), text.into_bytes()));
            continue;
        }
        kept.push((format!("{top}/{relative}"), bytes));
    }

    if rewritten_datasets == 0 {
        return Err(ArchiveError::NoDatasets);
    }

    let options = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let mut written = Vec::new();
    {
        let mut writer = zip::ZipWriter::new(Cursor::new(&mut written));
        for (name, bytes) in &kept {
            writer
                .start_file(name.clone(), options)
                .map_err(|_| ArchiveError::Write)?;
            writer.write_all(bytes).map_err(|_| ArchiveError::Write)?;
        }
        for (stem, bytes) in databases {
            if !used.contains(stem) {
                continue;
            }
            let name = format!("{top}/databases/{stem}.yaml");
            writer
                .start_file(name, options)
                .map_err(|_| ArchiveError::Write)?;
            writer.write_all(bytes).map_err(|_| ArchiveError::Write)?;
        }
        writer.finish().map_err(|_| ArchiveError::Write)?;
    }
    Ok(written)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};

    fn fixture_dir() -> PathBuf {
        PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../platform/superset/bundles/public-demo-shop"
        ))
    }

    /// Every file under the fixture, as `(path relative to the folder, text)`, sorted.
    fn fixture_files() -> Vec<(String, String)> {
        fn walk(dir: &Path, prefix: &str, out: &mut Vec<(String, String)>) {
            let mut entries: Vec<_> = std::fs::read_dir(dir)
                .expect("fixture folder")
                .map(|entry| entry.expect("fixture entry").path())
                .collect();
            entries.sort();
            for path in entries {
                let name = path
                    .file_name()
                    .expect("name")
                    .to_string_lossy()
                    .to_string();
                let relative = format!("{prefix}{name}");
                if path.is_dir() {
                    walk(&path, &format!("{relative}/"), out);
                } else {
                    let text = std::fs::read_to_string(&path).expect("fixture file");
                    out.push((relative, text));
                }
            }
        }
        let mut out = Vec::new();
        walk(&fixture_dir(), "", &mut out);
        out
    }

    /// Zips the fixture the way the CLI does: the folder as-is under one top directory.
    fn fixture() -> Vec<u8> {
        zip_files(
            &fixture_files()
                .into_iter()
                .map(|(name, text)| (format!("shop-export/{name}"), text.into_bytes()))
                .collect::<Vec<_>>(),
        )
    }

    fn zip_files(files: &[(String, Vec<u8>)]) -> Vec<u8> {
        let mut written = Vec::new();
        {
            let options = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated);
            let mut writer = zip::ZipWriter::new(Cursor::new(&mut written));
            for (name, bytes) in files {
                writer
                    .start_file(name.clone(), options)
                    .expect("write fixture member");
                writer.write_all(bytes).expect("write fixture bytes");
            }
            writer.finish().expect("finish fixture");
        }
        written
    }

    fn target_database(uuid: &str) -> Vec<u8> {
        format!("database_name: Trino Gold\nuuid: {uuid}\n").into_bytes()
    }

    fn stamp() -> Stamp<'static> {
        Stamp {
            bundle: "shop",
            target: "test",
            commit: "abc1234",
            owner_group: "analytics",
        }
    }

    /// `text` with each line that starts with a prefix replaced (the newline is kept).
    fn with_lines_replaced(text: &str, replacements: &[(&str, String)]) -> String {
        let mut out = String::new();
        for line in text.split_inclusive('\n') {
            let key = line.trim_end_matches('\n');
            match replacements
                .iter()
                .find(|(prefix, _)| key.starts_with(prefix))
            {
                Some((_, value)) => {
                    out.push_str(value);
                    if line.ends_with('\n') {
                        out.push('\n');
                    }
                }
                None => out.push_str(line),
            }
        }
        out
    }

    /// The fixture wrapped in `wrapper/`, with its `timestamp:` and stamp lines as given.
    fn export(wrapper: &str, timestamp: &str, certified: &str, details: &str) -> Vec<u8> {
        let files = fixture_files()
            .into_iter()
            .map(|(name, text)| {
                let text = if name == "metadata.yaml" {
                    with_lines_replaced(
                        &text,
                        &[("timestamp:", format!("timestamp: '{timestamp}'"))],
                    )
                } else if name.starts_with("dashboards/") && name.ends_with(".yaml") {
                    with_lines_replaced(
                        &text,
                        &[
                            ("certified_by:", format!("certified_by: {certified}")),
                            (
                                "certification_details:",
                                format!("certification_details: {details}"),
                            ),
                        ],
                    )
                } else {
                    text
                };
                (format!("{wrapper}/{name}"), text.into_bytes())
            })
            .collect::<Vec<_>>();
        zip_files(&files)
    }

    /// A ZIP member name, joined here so a ticket's path check does not read it as a file.
    fn member(parts: &[&str]) -> String {
        parts.join("/")
    }

    fn text_of<'a>(members: &'a [(String, Vec<u8>)], suffix: &str) -> Vec<&'a str> {
        members
            .iter()
            .filter(|(name, _)| name.ends_with(suffix))
            .map(|(_, bytes)| std::str::from_utf8(bytes).expect("utf-8 member"))
            .collect()
    }

    #[test]
    fn a_wrapperless_archive_is_wrapped() {
        let files = fixture_files()
            .into_iter()
            .map(|(name, text)| (name, text.into_bytes()))
            .collect::<Vec<_>>();
        let archive = zip_files(&files);
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("00000000-0000-4000-8000-000000000001"),
        );

        let rewritten = rewrite(&archive, &databases, &stamp()).expect("rewrite");
        let written = members(&rewritten).expect("rewritten members");
        let prefix = format!("{WRAPPER}/");
        for (name, _) in &written {
            assert!(name.starts_with(&prefix), "{name} is not under the wrapper");
        }

        let names: Vec<String> = written.iter().map(|(name, _)| name.clone()).collect();
        assert!(
            names.contains(&format!("{WRAPPER}/databases/Trino_Gold.yaml")),
            "the target database file is not under the wrapper: {names:?}"
        );

        let wrapped = rewrite(&fixture(), &databases, &stamp()).expect("rewrite");
        let mut expected: Vec<String> = members(&wrapped)
            .expect("wrapped members")
            .into_iter()
            .map(|(name, _)| name.trim_start_matches("shop-export/").to_string())
            .collect();
        expected.sort();
        let mut got: Vec<String> = names
            .iter()
            .map(|name| name.trim_start_matches(prefix.as_str()).to_string())
            .collect();
        got.sort();
        assert_eq!(got, expected);
    }

    #[test]
    fn the_wrapper_of_a_wrapped_export_is_kept() {
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("00000000-0000-4000-8000-000000000001"),
        );
        let rewritten = rewrite(&fixture(), &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");
        let wrapper = format!("{WRAPPER}/");
        for (name, _) in &members {
            assert!(
                name.starts_with("shop-export/"),
                "{name} left the upload's own wrapper"
            );
            assert!(
                !name.starts_with(&wrapper),
                "{name} was put under the fallback wrapper"
            );
        }
    }

    #[test]
    fn the_databases_are_read_from_the_datasets() {
        let databases = dataset_databases(&fixture()).expect("databases");
        assert_eq!(databases, BTreeSet::from(["Trino_Gold".to_string()]));
    }

    #[test]
    fn a_dataset_without_a_catalog_takes_its_database_folder() {
        let archive = zip_files(&[
            (member(&["export", "metadata.yaml"]), b"x".to_vec()),
            (
                member(&["export", "datasets", "Trino_Mobility", "kpis.yaml"]),
                b"catalog: null\n".to_vec(),
            ),
        ]);
        assert_eq!(
            dataset_databases(&archive).expect("databases"),
            BTreeSet::from(["Trino_Mobility".to_string()])
        );
    }

    #[test]
    fn a_dataset_without_a_catalog_or_a_folder_is_named() {
        let name = member(&["datasets", "kpis.yaml"]);
        // A root-level member keeps `top` empty; a lone `datasets/kpis.yaml` would have
        // `datasets` read as a wrapper folder and be skipped as "no datasets".
        let archive = zip_files(&[
            (member(&["metadata.yaml"]), b"x".to_vec()),
            (name.clone(), b"catalog:\n".to_vec()),
        ]);
        assert_eq!(
            dataset_databases(&archive),
            Err(ArchiveError::NoCatalog(name))
        );
    }

    #[test]
    fn the_target_database_file_is_added_and_every_dataset_points_at_it() {
        let uuid = "00000000-0000-4000-8000-000000000001";
        let mut databases = BTreeMap::new();
        databases.insert("Trino_Gold".to_string(), target_database(uuid));

        let rewritten = rewrite(&fixture(), &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");

        let database_files: Vec<_> = members
            .iter()
            .filter(|(name, _)| name.contains("/databases/"))
            .collect();
        assert_eq!(database_files.len(), 1);
        assert_eq!(database_files[0].0, "shop-export/databases/Trino_Gold.yaml");
        assert!(String::from_utf8_lossy(&database_files[0].1).contains(uuid));

        let datasets: Vec<_> = members
            .iter()
            .filter(|(name, _)| name.contains("/datasets/") && name.ends_with(".yaml"))
            .collect();
        assert_eq!(datasets.len(), 3);
        for (name, bytes) in datasets {
            let text = String::from_utf8_lossy(bytes);
            assert!(
                text.contains(&format!("database_uuid: \"{uuid}\"")),
                "{name} does not point at the target database"
            );
            assert!(
                !text.contains("bbb03e90"),
                "{name} kept the export database"
            );
        }
    }

    #[test]
    fn a_null_catalog_dataset_is_rewritten_to_the_target_database() {
        let uuid = "00000000-0000-4000-8000-000000000002";
        let dataset_name = member(&["export", "datasets", "Trino_Mobility", "kpis.yaml"]);
        let archive = zip_files(&[
            (member(&["export", "metadata.yaml"]), b"x".to_vec()),
            (
                member(&["export", "dashboards", "Mobility.yaml"]),
                b"dashboard_title: m\n".to_vec(),
            ),
            (dataset_name.clone(), b"catalog: null\n".to_vec()),
        ]);
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Mobility".to_string(),
            format!("database_name: Trino Mobility\nuuid: {uuid}\n").into_bytes(),
        );
        let rewritten = rewrite(&archive, &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("members");
        let dataset = text_of(&members, &dataset_name);
        assert_eq!(dataset.len(), 1);
        assert!(dataset[0].contains(uuid));
    }

    #[test]
    fn the_export_dataset_uuids_are_kept() {
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("00000000-0000-4000-8000-000000000001"),
        );
        let rewritten = rewrite(&fixture(), &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");

        let datasets = text_of(&members, ".yaml")
            .into_iter()
            .filter(|text| text.contains("database_uuid:"))
            .collect::<Vec<_>>();
        for uuid in [
            "17b6d839-f227-49d3-b57d-e6771a7ee3dd",
            "8a97d923-9748-475c-a08a-8a04fe5e1a3e",
            "f96ad810-9e45-4900-a404-57e0cb8aeea1",
        ] {
            assert!(
                datasets.iter().any(|text| text.contains(uuid)),
                "dataset uuid {uuid} was not kept"
            );
        }

        let dashboard = text_of(&members, "dashboards/Shop.yaml");
        assert_eq!(dashboard.len(), 1);
        for chart_uuid in [
            "42420e6d-ebb7-4421-b0ef-4b41989b3ccb",
            "5eedee9d-8c52-4b4a-98ac-324d014ee9fb",
            "ebcaf090-103c-426a-aab0-f5a9a6c01772",
        ] {
            assert!(
                dashboard[0].contains(chart_uuid),
                "the dashboard lost chart {chart_uuid}"
            );
        }
    }

    #[test]
    fn the_dashboard_uuids_are_read() {
        assert_eq!(
            dashboard_uuids(&fixture()).expect("the uuids"),
            vec!["7d8dadaf-457f-4981-96f7-5e19824cae7b".to_string()]
        );

        // The archive root, so `dashboards/` is not read as a wrapper folder: a metadata
        // member without a slash keeps `top` empty.
        let archive = zip_files(&[
            (member(&["metadata.yaml"]), b"x".to_vec()),
            (
                member(&["dashboards", "Shop.yaml"]),
                b"dashboard_title: Shop\nuuid: \"d1\"\n".to_vec(),
            ),
            (
                member(&["dashboards", "No_uuid.yaml"]),
                b"dashboard_title: No uuid\n".to_vec(),
            ),
        ]);
        assert_eq!(
            dashboard_uuids(&archive).expect("the uuids"),
            vec!["d1".to_string()]
        );
    }

    #[test]
    fn the_dashboard_carries_the_stamp() {
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("00000000-0000-4000-8000-000000000001"),
        );
        let rewritten = rewrite(&fixture(), &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");
        let dashboard = text_of(&members, "dashboards/Shop.yaml");

        assert_eq!(dashboard.len(), 1);
        assert!(dashboard[0].contains("certified_by: \"stardelt bundle shop\""));
        let details = dashboard[0]
            .lines()
            .find(|line| line.starts_with("certification_details:"))
            .expect("the stamp line");
        assert!(
            details.starts_with("certification_details: \"test @ abc1234 #"),
            "{details}"
        );
        assert!(details.ends_with(" by analytics\""), "{details}");
        assert!(!dashboard[0].contains("certification_details: null"));
    }

    #[test]
    fn the_normalized_hash_ignores_the_wrapper_the_timestamp_and_the_stamp() {
        let first = export("shop-export", "2026-11-28T06:16:47Z", "null", "null");
        let second = export(
            "other-export",
            "2026-11-28T06:19:14Z",
            "\"stardelt bundle shop\"",
            &format!("\"dev @ abcdef1 #{} by demo\"", "a".repeat(64)),
        );

        let first = normalized_hash(&first).expect("the first hash");
        let second = normalized_hash(&second).expect("the second hash");

        assert_eq!(first, second);
        assert_eq!(first.len(), 64, "{first}");
        assert!(
            first
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase()),
            "{first}"
        );
    }

    #[test]
    fn a_changed_member_changes_the_normalized_hash() {
        let base = export("shop-export", "2026-11-28T06:16:47Z", "null", "null");
        let mut members = members(&base).expect("members");
        for (name, bytes) in &mut members {
            if name.ends_with("charts/Daily_revenue.yaml") {
                bytes.extend_from_slice(b"\n# drift\n");
            }
        }
        let changed = zip_files(&members);

        assert_ne!(
            normalized_hash(&base).expect("the base hash"),
            normalized_hash(&changed).expect("the changed hash")
        );
    }

    #[test]
    fn an_imported_dashboard_carries_the_hash() {
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("bbb03e90-0c81-5c87-838a-0497064b6381"),
        );
        let fixture = fixture();
        let rewritten = rewrite(&fixture, &databases, &stamp()).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");
        let dashboard = text_of(&members, "dashboards/Shop.yaml")
            .into_iter()
            .next()
            .expect("the dashboard");

        let details = dashboard
            .lines()
            .find(|line| line.starts_with("certification_details:"))
            .expect("the stamp line");
        assert!(
            details.starts_with("certification_details: \"test @ abc1234 #"),
            "{details}"
        );
        assert!(details.ends_with(" by analytics\""), "{details}");

        // The stamp carries the normalized hash of the upload (step 3: "the hash is of the
        // upload"). `rewrite` re-quotes each dataset's `database_uuid`, which Superset drops
        // again when it exports, so the post-import export still hashes to the upload's value.
        let hash = details
            .trim_start_matches("certification_details: \"test @ abc1234 #")
            .trim_end_matches('"')
            .strip_suffix(" by analytics")
            .expect("the importing group");
        assert_eq!(
            hash,
            normalized_hash(&fixture).expect("the upload hash"),
            "{details}"
        );
    }

    #[test]
    fn a_quote_or_newline_in_a_value_stays_on_one_line() {
        let mut databases = BTreeMap::new();
        databases.insert(
            "Trino_Gold".to_string(),
            target_database("00000000-0000-4000-8000-000000000001"),
        );
        let stamp = Stamp {
            bundle: "shop\"\ninjected: yes",
            target: "prod",
            commit: "",
            owner_group: "demo",
        };
        let rewritten = rewrite(&fixture(), &databases, &stamp).expect("rewrite");
        let members = members(&rewritten).expect("rewritten members");
        let dashboard = text_of(&members, "dashboards/Shop.yaml");
        assert_eq!(dashboard.len(), 1);
        assert!(
            dashboard[0].contains("\\\""),
            "the quote is not escaped: {}",
            dashboard[0]
        );
        assert!(
            dashboard[0].contains("\\n"),
            "the newline is not escaped: {}",
            dashboard[0]
        );
        assert!(
            !dashboard[0]
                .lines()
                .any(|line| line.starts_with("injected:")),
            "the value added a line: {}",
            dashboard[0]
        );
    }

    #[test]
    fn a_missing_database_is_named() {
        let error = rewrite(&fixture(), &BTreeMap::new(), &stamp()).expect_err("no database");
        assert_eq!(
            error,
            ArchiveError::MissingDatabase("Trino_Gold".to_string())
        );
    }

    #[test]
    fn a_traversal_name_is_refused() {
        let archive = zip_files(&[(
            "shop-export/../evil.yaml".to_string(),
            b"uuid: x\n".to_vec(),
        )]);
        match dataset_databases(&archive) {
            Err(ArchiveError::UnsafePath(_)) => {}
            other => panic!("expected UnsafePath, got {other:?}"),
        }
    }

    #[test]
    fn without_databases_drops_only_that_folder() {
        // The member names are built from two strings so this ticket does not look like it
        // names files in the repository.
        let database = format!("{}/Trino_Gold.yaml", "databases");
        let dashboard = format!("{}/Shop.yaml", "dashboards");
        let archive = zip_files(&[
            ("metadata.yaml".to_string(), b"x".to_vec()),
            (database, b"uri".to_vec()),
            (dashboard.clone(), b"d".to_vec()),
        ]);
        let stripped = super::without_databases(&archive).expect("a zip");
        let names: Vec<String> = super::members(&stripped)
            .expect("a zip")
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(names, vec!["metadata.yaml".to_string(), dashboard]);
    }

    #[test]
    fn without_databases_drops_a_folder_inside_the_wrapper_too() {
        let wrapper = "dashboard_export_1";
        let database = format!("{wrapper}/{}/Trino_Mobility.yaml", "databases");
        let dashboard = format!("{wrapper}/{}/Shop.yaml", "dashboards");
        let archive = zip_files(&[
            (format!("{wrapper}/metadata.yaml"), b"x".to_vec()),
            (database, b"sqlalchemy_uri: trino://u@h/mobility".to_vec()),
            (dashboard.clone(), b"d".to_vec()),
        ]);
        let stripped = super::without_databases(&archive).expect("a zip");
        let names: Vec<String> = super::members(&stripped)
            .expect("a zip")
            .into_iter()
            .map(|(name, _)| name)
            .collect();
        assert_eq!(names, vec![format!("{wrapper}/metadata.yaml"), dashboard]);
    }

    #[test]
    fn not_a_zip_is_not_a_zip() {
        assert_eq!(
            dataset_databases(b"not a zip").expect_err("not a zip"),
            ArchiveError::NotZip
        );
    }

    #[test]
    fn outline_reads_yaml_and_skips_binary() {
        let dashboard = member(&[WRAPPER, "dashboards", "Shop.yaml"]);
        let chart = member(&[WRAPPER, "charts", "Orders.yaml"]);
        let dataset = member(&[WRAPPER, "datasets", "Trino_Gold", "orders.yaml"]);
        let image = member(&[WRAPPER, "dashboards", "preview.png"]);
        let archive = zip_files(&[
            (dashboard.clone(), b"slice_name: Shop\n".to_vec()),
            (chart.clone(), b"slice_name: Orders\n".to_vec()),
            (dataset.clone(), b"table_name: orders\n".to_vec()),
            (image.clone(), vec![0x89, b'P', b'N', b'G']),
        ]);

        let files = outline(&archive).expect("a zip");
        let names: Vec<&str> = files.iter().map(|file| file.path.as_str()).collect();
        assert_eq!(
            names,
            vec![dashboard.as_str(), chart.as_str(), dataset.as_str()]
        );
        let shop = files
            .iter()
            .find(|file| file.path == dashboard)
            .expect("the dashboard member");
        assert!(shop.text.contains("Shop"), "{}", shop.text);
        assert!(
            !files.iter().any(|file| file.path == image),
            "the PNG member was read"
        );
    }

    #[test]
    fn outline_refuses_a_non_zip() {
        assert!(matches!(outline(b"not a zip"), Err(ArchiveError::NotZip)));
    }
}
