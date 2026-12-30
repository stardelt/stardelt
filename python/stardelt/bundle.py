"""Bundles (design/pipeline-publishing.md, section 7.1): a directory in Git with ``bundle.yaml`` that describes what a
team publishes, and the offline check ``stardelt bundle validate``.

The check needs no host and no sign-in. It is deliberately *less* than the server's plan (the server knows whether a
principal is ready or a notebook version exists); it catches what a pull request can be refused for before anything runs.
"""

import difflib
import gzip
import hashlib
import io
import json
import re
import subprocess
import sys
import tarfile
from datetime import datetime, timedelta, timezone
from pathlib import Path, PurePosixPath
from urllib.parse import quote

import yaml

from stardelt import api, apply, lineage, runs

KEYS = {"bundle", "dashboards", "evals", "variables", "include", "files", "migrations", "requires", "targets", "context"}
KINDS = ("Pipeline", "StreamApp")
PIPELINE_ONLY = ("sql", "sqlFile", "notebook", "python", "schedule", "params", "tasks", "publish", "triggers")
NAME = re.compile(r"^[a-z0-9][a-z0-9-]{1,38}[a-z0-9]$")
PREVIEW = re.compile(r"^[a-z0-9]([a-z0-9-]{0,18}[a-z0-9])?$")
TASK_NAME = re.compile(r"^[a-z0-9][a-z0-9_-]{0,62}$")
MAX_TASKS = 30
MAX_TASK_DEPS = 8
GROUP = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
# The CRD's rule for a task's `writes` (operator/crates/stardelt-operator/src/crd.rs).
TABLE = re.compile(r"^[^ .]+\.[^ .]+\.[^ .]+$")
VARIABLE = re.compile(r"^[a-z][a-z0-9_]{0,39}$")
CONNECTION = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
USE = re.compile(r"\$\{var\.([A-Za-z0-9_]+)\}")
NOTEBOOK_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._ -]{0,127}\.ipynb$")
PYTHON_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._ -]{0,127}\.py$")
DBT_KEYS = ("project", "select", "batches", "threads", "vars")
DBT_PROJECT = re.compile(r"^[a-z][a-z0-9-]{0,38}$")
# A ``project: <name>/`` is a top-level directory of the bundle, packed and published by the deploy (#1894 B).
DBT_PROJECT_DIR = re.compile(r"^([a-z][a-z0-9-]{0,38})/$")
MAX_DBT_ARCHIVE_BYTES = 20 * 1024 * 1024
MAX_DBT_PROJECT_FILES = 1000
MAX_DBT_PROJECT_BYTES = 200 * 1024 * 1024
DELTA_SNAPSHOT_KEYS = ("source", "target", "targetLocation")
S3_LOCATION = re.compile(r"^s3://[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]/[^\s\x00-\x1f]{1,440}$")
DELTA_SNAPSHOT_NEEDS_CONFIG = "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
DELTA_SNAPSHOT_ONLY_KEYS = "a delta-snapshot task accepts only config.source, config.target and config.targetLocation"
DELTA_SNAPSHOT_BAD_LOCATION = "delta-snapshot config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
DELTA_SNAPSHOT_BAD_TARGET = "delta-snapshot config.target must be <catalog>.<namespace>.<table>"
DELTA_SNAPSHOT_SHARED_LOCATION = "delta-snapshot config.targetLocation must be a separate empty location, not the source, inside it or above it"
INGEST_KEYS = ("volume", "prefix", "glob", "format", "target", "mode", "mergeKeys", "schemaEvolution", "quarantineTable", "checkpointTable", "formatOptions")
INGEST_FORMATS = ("csv", "json", "parquet")
INGEST_MODES = ("append", "merge")
INGEST_SCHEMA_EVOLUTIONS = ("addColumns", "rescue", "fail")
INGEST_FORMAT_OPTION_KEYS = ("delimiter", "header", "encoding", "multiline", "compression")
INGEST_VOLUME = re.compile(r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
INGEST_TABLE = re.compile(r"^[^\s.]+\.[^\s.]+\.[^\s.]+$")
QUALITY_KEYS = ("name", "sql", "severity")
QUALITY_SEVERITIES = ("error", "warn")
CHECK_NAME = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]{0,62}$")
MAX_CHECKS = 50
MAX_CHECK_SQL = 20000
SPARK_KEYS = ("project", "refresh", "fullRefresh")
MAX_SPARK_FILES = 64
MAX_SPARK_FILE_BYTES = 64 * 1024
MAX_SPARK_GRAPH_BYTES = 256 * 1024
# Directories a graph never carries to the run pod.
SPARK_SKIPPED_DIRS = ("__pycache__", ".git")
CONTEXT_KEYS = ("tables",)
MAX_CONTEXT_TABLES = 50
MAX_GUIDE = 16000
# A bundle's fixed eval set (#125): a question with a known answer, the same three shapes
# the server's `validate_expected` (nova/backend/src/evals.rs) takes.
EVAL_KEYS = ("question", "expected")
MAX_EVALS = 50
MAX_EVAL_QUESTION = 500
MAX_EVAL_ROWS = 100
MAX_EVAL_VALUES = 50
MAX_EVAL_CELL = 500
MAX_EVAL_TABLES = 10
EVAL_TABLE = re.compile(r"^[^ .]+\.[^ .]+$")
# A bundle names folders that `stardelt dashboards export` wrote: each holds `metadata.yaml`
# and a `dashboards/` child, never `databases/` (#115 b).
MAX_DASHBOARD_FOLDERS = 20
MAX_DASHBOARD_FILES = 100
# The store's own limits (nova/backend/src/metric_definitions.rs): a bundle checks them offline
# with the same sentences, so a refused write is caught in the pull request, not in CI.
METRIC_KEYS = ("name", "description", "expression", "timeColumn", "dimensions")
MAX_METRICS = 20
MAX_METRIC_NAME = 64
MAX_METRIC_DESCRIPTION = 500
MAX_METRIC_EXPRESSION = 2000
MAX_METRIC_DIMENSIONS = 10
METRIC_NAME = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
COLUMN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# The CRD's `project` pattern and 128-character limit (operator/crates/stardelt-operator/src/crd.rs).
SPARK_PROJECT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/-]{1,127}$")
# What `spark-pipeline.yml` may not set: stardelt sets them at run time (#80).
SPARK_OWNED_KEYS = ("catalog", "database", "storage")
MIGRATION = re.compile(r"^\d{3}_[a-z0-9_]+\.sql$")
CATALOG = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
# A migration statement that names a table whose change can have downstream impact. Only the
# statements the pattern can read without a SQL grammar; anything else draws no impact line.
CHANGE = re.compile(
    r"(?is)\b(?:drop|truncate)\s+table(?:\s+if\s+exists)?\s+([a-z0-9_.]+)"
    r"|\balter\s+table(?:\s+if\s+exists)?\s+([a-z0-9_.]+)"
)
MODES = ("development", "production")
DRIFT = ("warn", "block", "heal")
GATE_FAIL = ("none", "rollback")
MAX_FILES = 100
MAX_BYTES = 5 * 1024 * 1024

# What a credential in a bundle file tends to look like: a non-trivial value assigned to a name people use for a
# secret, or a PEM private key. Deliberately narrow — a warning on every statement teaches people to ignore the
# channel. A list, not a promise (stardelt/stardelt#104).
SECRET = re.compile(
    r"(?i)(?:^|[^A-Za-z0-9_.-])"
    r"(password|passwd|secret|api[_-]?key|apikey|access[_-]?key|private[_-]?key|client[_-]?secret|token)"
    r"""\s*[:=]\s*['"]?[^\s'"]{8,}"""
)
PRIVATE_KEY = re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")


def _linked(root, path):
    """True when ``path`` or a directory between it and ``root`` is a symbolic link."""
    return any(p.is_symlink() for p in [path, *path.parents] if p != root and root in p.parents)


def _files(root, patterns, what, problems):
    """The regular files inside ``root`` that ``patterns`` match, as sorted relative POSIX paths."""
    found = set()
    if not isinstance(patterns, list) or not patterns or not all(isinstance(p, str) and p for p in patterns):
        problems.append((what, "must be a list of file patterns"))
        return []
    for pattern in patterns:
        if pattern.startswith("/") or ".." in Path(pattern).parts:
            problems.append((what, f"{pattern}: a pattern must stay inside the bundle (no absolute path, no ..)"))
            continue
        matched = 0
        for path in sorted(root.glob(pattern)):
            relative = path.relative_to(root)
            if ".git" in relative.parts:
                problems.append((str(relative), "a path inside .git is not allowed"))
            elif _linked(root, path):
                problems.append((str(relative), "a symbolic link is not allowed"))
            elif path.is_file():
                if path.stat().st_size > MAX_BYTES:
                    problems.append((str(relative), f"larger than {MAX_BYTES // (1024 * 1024)} MiB"))
                else:
                    found.add(relative.as_posix())
                    matched += 1
        if not matched:
            problems.append((what, f"{pattern}: matches no file"))
    return sorted(found)


def _migrations(root, spec, problems):
    """The migration files of a ``migrations:`` block as ``[{name, sha256, sql}]``, sorted by name.

    ``name`` is the file's basename, ``sha256`` the hash of its bytes and ``sql`` those bytes decoded as
    UTF-8: Nova compares the hash with its ledger, so a changed file is refused rather than re-run.
    """
    if not isinstance(spec, dict):
        problems.append(("migrations", "must be a mapping with catalog and files"))
        return []
    for key in sorted(set(spec) - {"catalog", "files"}):
        problems.append(("migrations", f"unknown key {key!r} (known: catalog, files)"))
    catalog = spec.get("catalog")
    if not (isinstance(catalog, str) and CATALOG.match(catalog)):
        problems.append(("migrations.catalog", "must be a catalog name: 1 to 63 characters, lower-case letters, digits and dashes, starting with a letter or digit"))
    out, seen = [], set()
    for relative in _files(root, spec.get("files"), "migrations.files", problems):
        name = PurePosixPath(relative).name
        if not MIGRATION.match(name):
            problems.append((relative, "a migration is named NNN_<words>.sql: three digits, an underscore, then lower-case letters, digits and underscores"))
            continue
        if name in seen:
            problems.append((relative, f"two migration files are named {name}"))
            continue
        seen.add(name)
        raw = (root / relative).read_bytes()
        out.append({"name": name, "sha256": hashlib.sha256(raw).hexdigest(), "sql": raw.decode("utf-8")})
    return sorted(out, key=lambda migration: migration["name"])


def _metric_problems(at, metrics, problems):
    """Check one table's `metrics:` list with the rules Nova's store enforces."""
    if not isinstance(metrics, list) or not metrics:
        problems.append((at, "must be a list of at least one metric"))
        return
    if len(metrics) > MAX_METRICS:
        problems.append((at, f"holds more than {MAX_METRICS} metrics"))
    seen = set()
    for index, metric in enumerate(metrics):
        where = f"{at}[{index}]"
        if not isinstance(metric, dict):
            problems.append((where, "must be a mapping with name, description and expression"))
            continue
        for key in sorted(set(metric) - set(METRIC_KEYS)):
            problems.append((where, f"unknown key {key!r} (known: {', '.join(METRIC_KEYS)})"))
        name = metric.get("name")
        if not isinstance(name, str) or not METRIC_NAME.match(name):
            problems.append((f"{where}.name", "must start with a lower-case letter and hold only lower-case letters, digits and underscores, at most 64"))
        elif name in seen:
            problems.append((f"{where}.name", f"{name} is named twice in this table"))
        else:
            seen.add(name)
        description = metric.get("description")
        if not isinstance(description, str) or not (1 <= len(description) <= MAX_METRIC_DESCRIPTION):
            problems.append((f"{where}.description", f"must be 1 to {MAX_METRIC_DESCRIPTION} characters"))
        expression = metric.get("expression")
        if (
            not isinstance(expression, str)
            or not (1 <= len(expression) <= MAX_METRIC_EXPRESSION)
            or ";" in expression
            or "--" in expression
            or "/*" in expression
        ):
            problems.append((f"{where}.expression", f"must be a SQL expression of 1 to {MAX_METRIC_EXPRESSION} characters: no semicolon and no comment"))
        time_column = metric.get("timeColumn")
        if time_column is not None and (not isinstance(time_column, str) or not COLUMN.match(time_column)):
            problems.append((f"{where}.timeColumn", "must be a column name"))
        dimensions = metric.get("dimensions", [])
        if not isinstance(dimensions, list) or len(dimensions) > MAX_METRIC_DIMENSIONS:
            problems.append((f"{where}.dimensions", f"must be at most {MAX_METRIC_DIMENSIONS} distinct column names"))
        else:
            for dimension in dimensions:
                if not isinstance(dimension, str) or not COLUMN.match(dimension):
                    problems.append((f"{where}.dimensions", f"must be at most {MAX_METRIC_DIMENSIONS} distinct column names"))
                    break
            if len(set(dimensions)) != len(dimensions):
                problems.append((f"{where}.dimensions", "a column is named twice"))


def _context_problems(section, problems):
    """Check a bundle's `context:` block: table guides and metrics, keyed catalog.namespace.table."""
    where = "context"
    if not isinstance(section, dict):
        problems.append((where, "must be a mapping with `tables`"))
        return
    for key in sorted(set(section) - set(CONTEXT_KEYS)):
        problems.append((where, f"unknown key {key!r} (known: {', '.join(CONTEXT_KEYS)})"))
    tables = section.get("tables")
    if not isinstance(tables, list) or not tables:
        problems.append((f"{where}.tables", "must be a list of at least one table"))
        return
    if len(tables) > MAX_CONTEXT_TABLES:
        problems.append((f"{where}.tables", f"holds more than {MAX_CONTEXT_TABLES} tables"))
    seen = set()
    for index, entry in enumerate(tables):
        at = f"{where}.tables[{index}]"
        if not isinstance(entry, dict):
            problems.append((at, "must be a mapping with `table` and a `guide` or `metrics`"))
            continue
        for key in sorted(set(entry) - {"table", "guide", "metrics"}):
            problems.append((at, f"unknown key {key!r} (known: table, guide, metrics)"))
        name = entry.get("table")
        if not isinstance(name, str) or not TABLE.match(name):
            problems.append((f"{at}.table", "must be catalog.namespace.table"))
        elif name in seen:
            problems.append((f"{at}.table", f"{name} is named twice"))
        else:
            seen.add(name)
        guide = entry.get("guide")
        if guide is not None and (not isinstance(guide, str) or not guide.strip()):
            problems.append((f"{at}.guide", "must be a non-empty string"))
        elif isinstance(guide, str) and len(guide.strip()) > MAX_GUIDE:
            problems.append((f"{at}.guide", f"must be at most {MAX_GUIDE} characters"))
        elif isinstance(guide, str) and "\x00" in guide:
            problems.append((f"{at}.guide", "must not contain a NUL character"))
        if guide is None and "metrics" not in entry:
            problems.append((at, "needs a `guide`, a `metrics` list, or both"))
        if "metrics" in entry:
            _metric_problems(f"{at}.metrics", entry["metrics"], problems)


def _expected_problem(expected):
    """Nova's `validate_expected` in one sentence, or ``None`` when the answer is fine."""
    if not isinstance(expected, dict) or len(expected) != 2:
        return "expected must be an object with kind rows, value or uses"
    kind = expected.get("kind")
    if kind == "rows":
        rows = expected.get("rows")
        if (
            not isinstance(rows, list)
            or not (1 <= len(rows) <= MAX_EVAL_ROWS)
            or any(
                not isinstance(row, list)
                or not (1 <= len(row) <= MAX_EVAL_VALUES)
                or any(
                    isinstance(cell, str) and len(cell) > MAX_EVAL_CELL
                    or not isinstance(cell, (str, int, float, bool, type(None)))
                    for cell in row
                )
                for row in rows
            )
        ):
            return "expected.rows must hold 1 to 100 rows of 1 to 50 values, each a string of at most 500 characters, a number, a boolean or null"
        return None
    if kind == "value":
        value = expected.get("value")
        if not isinstance(value, (str, int, float, bool, type(None))):
            return "expected.value must be a string, a number, a boolean or null"
        return None
    if kind == "uses":
        tables = expected.get("tables")
        if (
            not isinstance(tables, list)
            or not (1 <= len(tables) <= MAX_EVAL_TABLES)
            or not all(isinstance(t, str) and EVAL_TABLE.match(t) for t in tables)
        ):
            return "expected.tables must hold 1 to 10 namespace.table names"
        return None
    return "expected must be an object with kind rows, value or uses"


def _evals_problems(section, problems):
    """Check a ``evals:`` block offline; appends problems and returns its questions or []."""
    where = "evals"
    if not isinstance(section, dict):
        problems.append((where, "must be a mapping with catalog and questions"))
        return []
    for key in sorted(set(section) - {"catalog", "questions"}):
        problems.append((where, f"unknown key {key!r} (known: catalog, questions)"))
    if not isinstance(section.get("catalog"), str) or not CATALOG.match(section["catalog"]):
        problems.append((where + ".catalog", "must be a catalog name: 1 to 63 characters, lower-case letters, digits and dashes, starting with a letter or digit"))
    questions = section.get("questions")
    if not isinstance(questions, list) or not questions:
        problems.append((where + ".questions", "must be a list of questions"))
        return []
    if len(questions) > MAX_EVALS:
        problems.append((where + ".questions", f"more than {MAX_EVALS} questions"))
    checked = []
    for index, entry in enumerate(questions):
        at = f"{where}.questions[{index}]"
        if not isinstance(entry, dict):
            problems.append((at, "must be a mapping with question and expected"))
            continue
        for key in sorted(set(entry) - set(EVAL_KEYS)):
            problems.append((at, f"unknown key {key!r} (known: expected, question)"))
        question = entry.get("question")
        if not isinstance(question, str) or not (1 <= len(question.strip()) <= MAX_EVAL_QUESTION):
            problems.append((at + ".question", "must be 1 to 500 characters"))
            continue
        problem = _expected_problem(entry.get("expected"))
        if problem:
            problems.append((at + ".expected", problem))
            continue
        checked.append({"question": question.strip(), "expected": entry["expected"]})
    return checked


def _substitute(text, values, problems, where):
    def one(match):
        name = match.group(1)
        if name not in values:
            problems.append((where, f"${{var.{name}}} has no value"))
            return match.group(0)
        return str(values[name])

    return USE.sub(one, text)


def _stream_problems(where, doc, owner):
    """What a ``StreamApp`` include file must say, offline. Nova checks the rest (the cluster,
    the principal, the topic's existence) when the bundle is planned or deployed."""
    problems = []
    if doc.get("ownerGroup", owner) != owner:
        problems.append((where, f"ownerGroup {doc['ownerGroup']!r} is not the bundle's group {owner!r}"))
    for key in PIPELINE_ONLY:
        if key in doc:
            problems.append((where, f"a StreamApp is not a pipeline: remove {key}"))
    source = doc.get("source") if isinstance(doc.get("source"), dict) else {}
    if not (isinstance(source.get("topic"), str) and source["topic"]):
        problems.append((where, "a StreamApp needs source.topic"))
    if "connectionRef" in source and not (isinstance(source["connectionRef"], str) and source["connectionRef"]):
        problems.append((where, "source.connectionRef is a Connection name"))
    sink = doc.get("sink") if isinstance(doc.get("sink"), dict) else {}
    if not (isinstance(sink.get("catalog"), str) and sink["catalog"]):
        problems.append((where, "a StreamApp needs sink.catalog"))
    table = sink.get("table")
    parts = table.split(".") if isinstance(table, str) else []
    if len(parts) != 2 or not all(parts):
        problems.append((where, "sink.table is schema.table"))
    if "mode" in sink and sink["mode"] not in ("merge", "append"):
        problems.append((where, "sink.mode is merge or append"))
    if "mergeKeys" in sink and not (
        isinstance(sink["mergeKeys"], list) and all(isinstance(key, str) for key in sink["mergeKeys"])
    ):
        problems.append((where, "sink.mergeKeys is a list of column names"))
    if "restartPolicy" in doc and doc["restartPolicy"] not in ("always", "on-failure"):
        problems.append((where, "restartPolicy is always or on-failure"))
    return problems


def _notebook_problems(where, notebook, files):
    """What a notebook source must say, offline. Same rules for a pipeline and for one task."""
    problems = []
    if isinstance(notebook, dict) and "file" in notebook and notebook["file"] not in files:
        problems.append((where, f"notebook file {notebook['file']!r} is not among the bundle's files"))
    if isinstance(notebook, dict) and "file" in notebook:
        if not NOTEBOOK_NAME.match(PurePosixPath(str(notebook["file"])).name):
            problems.append(
                (where, f"notebook file {notebook['file']!r}: the file name must end in .ipynb, start with a letter or digit and use only letters, digits, '.', '_', '-' and spaces (at most 128 characters)")
            )
        if {"name", "objectVersion"} & set(notebook):
            problems.append((where, "a notebook that names a file cannot also name a version: remove name and objectVersion"))
        if "connection" in notebook:
            connection = notebook["connection"]
            if not isinstance(connection, str) or not CONNECTION.match(connection):
                problems.append((where, "notebook.connection is a Connection name (1 to 40 lower-case letters, digits and dashes)"))
    return problems


def _python_problems(where, python, files):
    """What a ``python`` task's source must say, offline: a ``.py`` file of the bundle, no version.
    The version is the deploy's: it publishes the file and pins the ``objectVersion`` it got."""
    if python is None:
        return []
    if not isinstance(python, dict):
        return [(where, "python must be a mapping with file")]
    problems = []
    file = python.get("file")
    if not isinstance(file, str) or file not in files:
        problems.append((where, f"python file {file!r} is not among the bundle's files"))
    elif not PYTHON_NAME.match(PurePosixPath(file).name):
        problems.append(
            (where, f"python file {file!r}: the file name must end in .py, start with a letter or digit and use only letters, digits, '.', '_', '-' and spaces (at most 128 characters)")
        )
    if {"name", "objectVersion"} & set(python):
        problems.append((where, "a python task that names a file cannot also name a version: remove name and objectVersion"))
    params = python.get("params")
    if params is not None and (
        not isinstance(params, dict)
        or not all(isinstance(k, str) and isinstance(v, str) for k, v in params.items())
    ):
        problems.append((where, "python params must be a mapping of string values"))
    return problems


def _dbt_tree(directory, project):
    """One bundle project's regular files as ``[(relative path, path)]``, sorted, with the publish's refusals.

    The limits are the archive's (#1894 B): a symlink reaches outside the bundle, so it is refused; so are
    more than ``MAX_DBT_PROJECT_FILES`` files and more than ``MAX_DBT_PROJECT_BYTES`` of file bytes.
    """
    root = Path(directory)
    base = root / project
    if _linked(root, base):
        raise apply.ApplyError(f"a symbolic link is not allowed: {project}")
    entries, total = [], 0
    for path in sorted(base.rglob("*")):
        relative = path.relative_to(base).as_posix()
        if _linked(root, path):
            raise apply.ApplyError(f"a symbolic link is not allowed: {relative}")
        if not path.is_file():
            continue
        total += path.stat().st_size
        entries.append((relative, path))
    entries.sort(key=lambda entry: entry[0])
    if len(entries) > MAX_DBT_PROJECT_FILES:
        raise apply.ApplyError(f"a dbt project is at most {MAX_DBT_PROJECT_FILES} files")
    if total > MAX_DBT_PROJECT_BYTES:
        raise apply.ApplyError(f"a dbt project is at most {MAX_DBT_PROJECT_BYTES // (1024 * 1024)} MiB")
    return entries


def _dbt_project_problems(where, root, project):
    """What a bundle project ``<name>/`` must hold, offline: its file, the vendored packages, the publish's limits."""
    name = project.rstrip("/")
    base = Path(root) / name
    if not base.is_dir() or not (base / "dbt_project.yml").is_file():
        return [(where, f"the dbt project {name}/ has no dbt_project.yml (a project: `<name>/` names a top-level directory of this bundle)")]
    problems = []
    if not (base / "profiles.yml").is_file():
        # The pod runs the project with its own profile (#1894 C), which reads the token, the host and the CA
        # from DBT_TRINO_JWT, DBT_TRINO_HOST and DBT_TRINO_CA, as demos/examples/shop/profiles.yml does.
        problems.append((where, f"the dbt project {name}/ has no profiles.yml (its profile reads DBT_TRINO_JWT, DBT_TRINO_HOST and DBT_TRINO_CA)"))
    try:
        _dbt_tree(root, name)
    except apply.ApplyError as err:
        problems.append((where, str(err)))
    if any((base / declared).is_file() for declared in ("packages.yml", "dependencies.yml")):
        # The deploy has no network, so `dbt deps` cannot fetch them.
        vendored = base / "dbt_packages"
        if not vendored.is_dir() or not any(path.is_file() for path in vendored.rglob("*")):
            problems.append((where, f"the project declares packages: vendor them in {name}/dbt_packages/ (the deploy has no network)"))
    return problems


def _dbt_problems(where, dbt, root):
    """What a ``dbt`` task must say, offline — the loader's own rules and sentences."""
    if dbt is None:
        return []
    if not isinstance(dbt, dict):
        return [(where, "dbt must be a mapping: project, and one of select and batches")]
    problems = [(where, f"dbt tasks accept only project, select, batches, threads and vars (found `{key}`)") for key in dbt if key not in DBT_KEYS]
    project = dbt.get("project")
    if not isinstance(project, str) or not (DBT_PROJECT.match(project) or DBT_PROJECT_DIR.match(project)):
        problems.append((where, "a dbt task needs project: a project under /opt/dbt/projects, or `<name>/` for a top-level directory of this bundle"))
    elif DBT_PROJECT_DIR.match(project):
        problems.extend(_dbt_project_problems(where, root, project))
    if ("select" in dbt) == ("batches" in dbt):
        problems.append((where, "a dbt task needs exactly one of select (one dbt selector) and batches (a list of 1 to 8 selectors, run in order)"))
    if "select" in dbt and (not isinstance(dbt["select"], str) or not dbt["select"].strip()):
        problems.append((where, "a dbt task needs exactly one of select (one dbt selector) and batches (a list of 1 to 8 selectors, run in order)"))
    if "batches" in dbt and not (isinstance(dbt["batches"], list) and 1 <= len(dbt["batches"]) <= 8 and all(isinstance(item, str) and item.strip() for item in dbt["batches"])):
        problems.append((where, "a dbt task needs exactly one of select (one dbt selector) and batches (a list of 1 to 8 selectors, run in order)"))
    threads = dbt.get("threads", 4)
    if not isinstance(threads, int) or isinstance(threads, bool) or not 1 <= threads <= 16:
        problems.append((where, "dbt threads must be a whole number from 1 to 16 (default 4)"))
    if "vars" in dbt and not (isinstance(dbt["vars"], dict) and all(isinstance(value, str) for value in dbt["vars"].values())):
        problems.append((where, "dbt vars must be a mapping of string values"))
    return problems


def _s3_overlap(a, b):
    """Whether two s3 locations are equal, one inside the other, or one above the other."""
    a = a[:-1] if a.endswith("/") else a
    b = b[:-1] if b.endswith("/") else b
    return a == b or b.startswith(a + "/") or a.startswith(b + "/")


def _delta_problems(where, task, kind):
    """What a ``delta-snapshot`` or ``delta-copy`` task must say, offline — the CRD's three config values."""
    if kind not in task:
        return []
    values = task[kind]
    if kind == "delta-snapshot":
        needs_config = DELTA_SNAPSHOT_NEEDS_CONFIG
        only_keys = DELTA_SNAPSHOT_ONLY_KEYS
        bad_location = DELTA_SNAPSHOT_BAD_LOCATION
        bad_target = DELTA_SNAPSHOT_BAD_TARGET
        shared_location = DELTA_SNAPSHOT_SHARED_LOCATION
    else:
        needs_config = f"a {kind} task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
        only_keys = f"a {kind} task accepts only config.source, config.target and config.targetLocation"
        bad_location = f"{kind} config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
        bad_target = f"{kind} config.target must be <catalog>.<namespace>.<table>"
        shared_location = f"{kind} config.targetLocation must be a separate empty location, not the source, inside it or above it"
    if not isinstance(values, dict):
        return [(where, f"{kind} must be a mapping with source, target and targetLocation")]
    problems = []
    if any(
        key not in values or not isinstance(values.get(key), str)
        for key in DELTA_SNAPSHOT_KEYS
    ):
        problems.append((where, needs_config))
    for key in values:
        if key not in DELTA_SNAPSHOT_KEYS:
            problems.append((where, only_keys))
            break
    source = values.get("source")
    target = values.get("target")
    target_location = values.get("targetLocation")
    if isinstance(source, str) and not S3_LOCATION.match(source):
        problems.append((where, bad_location))
    if isinstance(target_location, str) and not S3_LOCATION.match(target_location):
        problems.append((where, bad_location))
    if isinstance(target, str) and not (len(target) <= 400 and TABLE.match(target)):
        problems.append((where, bad_target))
    if (
        isinstance(source, str)
        and isinstance(target_location, str)
        and S3_LOCATION.match(source)
        and S3_LOCATION.match(target_location)
        and _s3_overlap(source, target_location)
    ):
        problems.append((where, shared_location))
    return problems


def _delta_snapshot_problems(where, task):
    return _delta_problems(where, task, "delta-snapshot")


def _delta_copy_problems(where, task):
    return _delta_problems(where, task, "delta-copy")


def _ingest_control_or_backslash(value):
    return "\\" in value or any(ord(ch) < 0x20 or 0x7F <= ord(ch) <= 0x9F for ch in value)


def _ingest_table_ok(table):
    return (
        isinstance(table, str)
        and len(table) <= 400
        and INGEST_TABLE.match(table) is not None
        and not _ingest_control_or_backslash(table)
    )


def _ingest_path_problems(where, field, value):
    relative = f"ingest-files {field} must be a relative path without .., // or a leading /"
    characters = f"ingest-files {field} must not contain backslash or control characters"
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 512
        or ".." in value
        or "//" in value
        or value.startswith("/")
    ):
        return [(where, relative)]
    if _ingest_control_or_backslash(value):
        return [(where, characters)]
    return []


def _ingest_files_problems(where, task):
    """What an ``ingest-files`` task must say, offline — the CRD's ingestFiles rules."""
    if "ingest-files" not in task:
        return []
    values = task["ingest-files"]
    if not isinstance(values, dict):
        return [(where, "ingest-files must be a mapping with format, target, mode and schemaEvolution")]
    problems = []
    if task.get("config"):
        problems.append((where, "an ingest-files task cannot set config: its parameters belong in ingestFiles"))
    has_volume = "volume" in values
    has_connection = "connection" in task
    if has_volume == has_connection:
        problems.append((where, "an ingest-files task needs exactly one of ingestFiles.volume and connection"))
    if has_volume:
        volume = values.get("volume")
        if (
            not isinstance(volume, str)
            or not 1 <= len(volume) <= 40
            or INGEST_VOLUME.match(volume) is None
        ):
            problems.append((where, "ingestFiles.volume must be a volume name (1 to 40 lower-case letters, digits and dashes, starting with a letter)"))
    fmt = values.get("format")
    if fmt not in INGEST_FORMATS:
        problems.append((where, "ingest-files format must be csv, json or parquet"))
    mode = values.get("mode", "append")
    if mode not in INGEST_MODES:
        problems.append((where, "ingest-files mode must be append or merge"))
    evolution = values.get("schemaEvolution", "addColumns")
    if evolution not in INGEST_SCHEMA_EVOLUTIONS:
        problems.append((where, "ingest-files schemaEvolution must be addColumns, rescue or fail"))
    merge_keys = values.get("mergeKeys", [])
    if not isinstance(merge_keys, list) or not all(isinstance(key, str) for key in merge_keys):
        problems.append((where, "ingest-files mergeKeys must be a list of column names"))
        merge_keys = []
    else:
        if len(merge_keys) > 16:
            problems.append((where, "ingest-files mergeKeys names at most 16 columns"))
        if any(not key or len(key) > 128 or _ingest_control_or_backslash(key) for key in merge_keys):
            problems.append((where, "ingest-files mergeKeys must name non-empty columns"))
        if len(set(merge_keys)) != len(merge_keys):
            problems.append((where, "ingest-files mergeKeys must name each column once"))
    if mode == "merge" and not merge_keys:
        problems.append((where, "an ingest-files task in merge mode needs at least one mergeKeys entry"))
    if mode == "append" and merge_keys:
        problems.append((where, "an ingest-files task names mergeKeys only in merge mode"))
    for field in ("prefix", "glob"):
        if field in values:
            problems.extend(_ingest_path_problems(where, field, values[field]))
    target = values.get("target")
    if not _ingest_table_ok(target):
        problems.append((where, "ingestFiles.target must be catalog.schema.table"))
    for field in ("quarantineTable", "checkpointTable"):
        if field in values and not _ingest_table_ok(values[field]):
            problems.append((where, f"ingestFiles.{field} must be catalog.schema.table"))
    present_tables = [target]
    if "quarantineTable" in values:
        present_tables.append(values["quarantineTable"])
    if "checkpointTable" in values:
        present_tables.append(values["checkpointTable"])
    named_tables = [table for table in present_tables if isinstance(table, str)]
    if len(set(named_tables)) != len(named_tables):
        problems.append((where, "ingestFiles target, quarantineTable and checkpointTable must name different tables"))
    options = values.get("formatOptions", {})
    if not isinstance(options, dict):
        problems.append((where, "ingestFiles.formatOptions must be a mapping of option names to strings"))
    else:
        if len(options) > 16:
            problems.append((where, "ingestFiles.formatOptions names at most 16 options"))
        for option, value in options.items():
            if not isinstance(value, str) or len(value) > 256:
                problems.append((where, "ingestFiles.formatOptions values are at most 256 characters"))
                break
            if _ingest_control_or_backslash(value):
                problems.append((where, "ingestFiles.formatOptions values must not contain backslash or control characters"))
                break
        for option in options:
            if option not in INGEST_FORMAT_OPTION_KEYS:
                problems.append((where, f"ingestFiles.formatOptions accepts only delimiter, header, encoding, multiline and compression (found `{option}`)"))
                break
    for key in values:
        if key not in INGEST_KEYS:
            problems.append((where, f"ingest-files accepts only volume, prefix, glob, format, target, mode, mergeKeys, schemaEvolution, quarantineTable, checkpointTable and formatOptions (found `{key}`)"))
            break
    return problems


def _quality_problems(where, quality):
    """What a ``quality`` task's checks must say, offline — the loader's own rules and sentences."""
    if quality is None:
        return []
    if not isinstance(quality, dict):
        return [(where, "quality must be a mapping with checks")]
    needs_checks = "a quality task needs checks (a list of 1 to 50 SQL assertions)"
    needs_name = (
        "a check needs a name (1 to 63 letters, digits, dashes or underscores, starting with a letter or a digit)"
    )
    needs_sql = "a check's sql must be a non-empty string of at most 20000 characters"
    checks = quality.get("checks")
    if not isinstance(checks, list) or not 1 <= len(checks) <= MAX_CHECKS:
        return [(where, needs_checks)]
    problems = []
    seen = []
    for check in checks:
        if not isinstance(check, dict):
            problems.append((where, needs_name))
            continue
        name = check.get("name")
        if not isinstance(name, str) or not CHECK_NAME.match(name):
            problems.append((where, needs_name))
            continue
        problems.extend(
            (where, f"a check accepts only name, sql and severity (found `{key}`)")
            for key in check
            if key not in QUALITY_KEYS
        )
        if name in seen:
            problems.append((where, "the check name is used twice"))
        seen.append(name)
        sql = check.get("sql")
        if not isinstance(sql, str) or not sql or len(sql) > MAX_CHECK_SQL:
            problems.append((where, needs_sql))
        if check.get("severity", "error") not in QUALITY_SEVERITIES:
            problems.append((where, "a check's severity must be error or warn"))
    return problems


def _wap_placeholder_problems(where, doc):
    """A `${table}` check needs a publishing mode (`wap` or `proposal`) and one written table — the loader's two rules (#114)."""
    tasks = doc.get("tasks") if isinstance(doc.get("tasks"), list) else []
    checks = [
        check
        for task in tasks
        if isinstance(task, dict) and isinstance(task.get("quality"), dict)
        for check in (task["quality"].get("checks") or [])
    ]
    if not any(isinstance(check, dict) and "${table}" in str(check.get("sql") or "") for check in checks):
        return []
    if doc.get("publish") not in ("wap", "proposal"):
        return [(where, "a check that names ${table} needs publish: wap in the pipeline")]
    tables = sorted(
        {
            table
            for task in tasks
            if isinstance(task, dict)
            for table in (task.get("writes") or [])
            if isinstance(table, str)
        }
    )
    if len(tables) > 1:
        return [(where,
                 f"${{table}} names the audit branch of one table, and this pipeline writes {len(tables)}: "
                 "name the table in the check, or split the pipeline")]
    return []


def _spark_glob_include_problem(include):
    """Spark's CLI accepts a file path or a folder ending in `/**`; anything else dies in the pod (#1031).

    Measured in #1025: `include: "*.sql"` answers
    `[PIPELINE_SPEC_INVALID_GLOB_PATTERN] Invalid glob pattern … Only file paths, or folder paths
    ending with /** are allowed.` The rule is checked here so the deploy refuses it, not the run.
    """
    if include.endswith("/**") and include.count("*") == 2 and len(include) > len("/**"):
        return None
    if "*" not in include and not include.endswith("/"):
        return None
    return include


def _spark_pipeline_problems(where, task, root):
    """What a ``spark-pipeline`` task must say, offline — the CRD's ``project`` rules and the file it names."""
    if "spark-pipeline" not in task:
        return []
    graph = task["spark-pipeline"]
    if not isinstance(graph, dict):
        return [(where, "spark-pipeline must be a mapping: project, refresh and fullRefresh")]
    problems = [
        (where, f"unknown key {key!r} (known: project, refresh, fullRefresh)")
        for key in graph
        if key not in SPARK_KEYS
    ]
    needs_project = "a spark-pipeline task needs project (the bundle directory with spark-pipeline.yml)"
    project = graph.get("project")
    if not isinstance(project, str) or not project:
        problems.append((where, needs_project))
        return problems
    if (
        not SPARK_PROJECT.match(project)
        or project.endswith("/")
        or any(part in ("..", ".git") for part in project.split("/"))
    ):
        problems.append((where, "project must be a relative directory inside the bundle"))
        return problems
    manifest = Path(root) / project / "spark-pipeline.yml"
    if not (Path(root) / project).is_dir() or not manifest.is_file():
        problems.append((where, f"project {project!r} has no spark-pipeline.yml"))
        return problems
    try:
        spec = yaml.safe_load(manifest.read_text(encoding="utf-8"))
    except (yaml.YAMLError, OSError) as err:
        problems.append((where, f"spark-pipeline.yml cannot be read: {str(err).splitlines()[0]}"))
        return problems
    if not isinstance(spec, dict):
        problems.append((where, "spark-pipeline.yml must be a mapping"))
        return problems
    # Spark's CLI reads every entry as `{glob: {include: …}}`; a bare string passes every later
    # check and dies in the pod with `TypeError: string indices must be integers` (#1006).
    libraries = spec.get("libraries")
    if libraries is not None:
        if not isinstance(libraries, list) or not libraries:
            problems.append((where, "spark-pipeline.yml libraries must be a list of glob entries"))
        else:
            for entry in libraries:
                include = None
                if isinstance(entry, dict) and isinstance(entry.get("glob"), dict):
                    include = entry["glob"].get("include")
                if not isinstance(include, str) or not include:
                    problems.append(
                        (where, "spark-pipeline.yml libraries entries need glob.include: <path or pattern>")
                    )
                    break
                if _spark_glob_include_problem(include):
                    problems.append(
                        (
                            where,
                            "spark-pipeline.yml libraries glob.include must be a file path or a folder "
                            f"ending in /**: '{include}'",
                        )
                    )
                    break
    if any(key in spec for key in SPARK_OWNED_KEYS):
        problems.append(
            (where, "spark-pipeline.yml must not set catalog, database or storage: stardelt sets them at run time (#80)")
        )
    # The two keys stardelt derives are not authorable, so the bundle must say where they come
    # from: the task's writes name one catalog and one schema, and the graph's session must know
    # that catalog (#80, #969). A graph without them deploys and then fails in the DAG.
    writes = task.get("writes")
    if not isinstance(writes, list) or not writes:
        problems.append(
            (where, "a spark-pipeline task needs writes: the catalog and schema the graph writes, as catalog.schema.table")
        )
        return problems
    if any(not isinstance(table, str) for table in writes):
        return problems  # the shape check below names the bad table
    targets = {table.rsplit(".", 1)[0] for table in writes}
    if len(targets) != 1:
        problems.append(
            (where, f"a spark-pipeline task writes into one catalog/schema, not {', '.join(sorted(targets))}")
        )
        return problems
    catalog = next(iter(targets)).split(".")[0]
    configuration = spec.get("configuration")
    key = f"spark.sql.catalog.{catalog}.type"
    if not isinstance(configuration, dict) or key not in configuration:
        problems.append(
            (where, f"spark-pipeline.yml has no `{key}` under configuration: the graph's session would not know catalog {catalog}")
        )
    return problems


def _spark_pipeline_files(root, project):
    """The graph's files, ``{relative path: text}``, for one project directory of the bundle.

    The loader caps one file at 64 KiB and a whole graph at 256 KiB (``#80`` S2b); a bad graph is an ``ApplyError``
    whose message is one sentence, so ``render`` can refuse it as a problem.
    """
    base = Path(root) / project
    contents = {}
    total = 0
    for path in sorted(base.rglob("*")):
        relative = path.relative_to(base).as_posix()
        if any(part in SPARK_SKIPPED_DIRS for part in relative.split("/")):
            continue
        # The graph is sent to the server, so it may not reach outside the bundle through a link.
        if _linked(root, path):
            raise apply.ApplyError(f"a symbolic link is not allowed: {relative}")
        if not path.is_file():
            continue
        if path.stat().st_size > MAX_SPARK_FILE_BYTES:
            raise apply.ApplyError(f"{relative} is larger than 64 KiB")
        try:
            data = path.read_bytes()
        except OSError:
            raise apply.ApplyError(f"the graph file {relative} cannot be read") from None
        # A NUL byte is what makes a file binary; Git and every text tool agree (git's own
        # `buffer_is_binary`), and UTF-8 decoding alone would accept it.
        if b"\x00" in data:
            raise apply.ApplyError(f"the graph file {relative} is not UTF-8 text")
        try:
            contents[relative] = data.decode("utf-8")
        except UnicodeDecodeError:
            raise apply.ApplyError(f"the graph file {relative} is not UTF-8 text") from None
        total += len(data)
    if "spark-pipeline.yml" not in contents:
        raise apply.ApplyError("the graph has no spark-pipeline.yml")
    if len(contents) > MAX_SPARK_FILES:
        raise apply.ApplyError("a spark-pipeline graph is at most 64 files")
    if total > MAX_SPARK_GRAPH_BYTES:
        raise apply.ApplyError("a spark-pipeline graph is at most 256 KiB")
    return contents


def _statement_count_problem(at, text):
    """Trino runs a task's SQL as one statement: refuse a second one (#1601)."""
    body = re.sub(r"--[^\n]*", "", text)
    body = re.sub(r"/\*.*?\*/", "", body, flags=re.S)
    body = re.sub(r"'(?:[^']|'')*'", "''", body)
    body = re.sub(r'"(?:[^"]|"")*"', '""', body)
    body = body.strip()
    if body.endswith(";"):
        body = body[:-1].rstrip()
    if ";" in body:
        return [(at, "one statement per task: Trino runs a task's SQL as one statement — split it into tasks joined by dependsOn")]
    return []


def _task_problems(where, tasks, files, root):
    """What a ``tasks`` list must say, offline: names, one source each (``sql``, ``sqlFile``, ``notebook``,
    ``python``, ``dbt``, ``quality``, ``spark-pipeline``, ``delta-snapshot``, ``delta-copy`` or ``ingest-files``), and the dependency graph."""
    problems = []
    if not isinstance(tasks, list) or not tasks:
        return [(where, "tasks must be a non-empty list")]
    if len(tasks) > MAX_TASKS:
        problems.append((where, f"at most {MAX_TASKS} tasks ({len(tasks)} given)"))
    names = []
    for index, task in enumerate(tasks, start=1):
        if not isinstance(task, dict):
            problems.append((where, f"task {index} must be a mapping"))
            continue
        name = task.get("name")
        if not isinstance(name, str) or not TASK_NAME.match(name):
            problems.append((where, f"task {index} needs a name matching ^[a-z0-9][a-z0-9_-]{{0,62}}$"))
            continue
        at = f"{where}, task {name!r}"
        if name in names:
            problems.append((at, "the name is used twice"))
        names.append(name)
        given = [k for k in ("sql", "sqlFile", "notebook", "python", "dbt", "quality", "spark-pipeline", "delta-snapshot", "delta-copy", "ingest-files") if k in task]
        if len(given) != 1:
            problems.append((at, "give exactly one of sql, sqlFile, notebook, dbt, quality, python, spark-pipeline, delta-snapshot, delta-copy or ingest-files"))
        problems.extend(_dbt_problems(at, task.get("dbt"), root))
        problems.extend(_quality_problems(at, task.get("quality")))
        problems.extend(_spark_pipeline_problems(at, task, root))
        problems.extend(_delta_snapshot_problems(at, task))
        problems.extend(_delta_copy_problems(at, task))
        problems.extend(_ingest_files_problems(at, task))
        if "sqlFile" in task and task["sqlFile"] not in files:
            problems.append((at, f"sqlFile {task['sqlFile']!r} is not among the bundle's files"))
        if isinstance(task.get("sql"), str):
            problems.extend(_statement_count_problem(at, task["sql"]))
        if task.get("sqlFile") in files:
            problems.extend(_statement_count_problem(at, (root / task["sqlFile"]).read_text(encoding="utf-8")))
        if "writes" in task:
            writes = task["writes"]
            if (
                not isinstance(writes, list)
                or len(writes) > 16
                or not all(isinstance(table, str) and TABLE.match(table) for table in writes)
            ):
                problems.append((at, "writes must be a list of at most 16 tables, each catalog.schema.table"))
            elif not any(
                kind in task for kind in ("sql", "sqlFile", "notebook", "spark-pipeline")
            ):
                problems.append(
                    (at, "only a sql, notebook or spark-pipeline task declares writes")
                )
        problems.extend(_notebook_problems(at, task.get("notebook"), files))
        problems.extend(_python_problems(at, task.get("python"), files))
        depends = task.get("dependsOn", [])
        if not isinstance(depends, list) or not all(isinstance(d, str) for d in depends):
            problems.append((at, "dependsOn must be a list of task names"))
            continue
        if len(depends) > MAX_TASK_DEPS:
            problems.append((at, f"at most {MAX_TASK_DEPS} dependsOn entries ({len(depends)} given)"))
        if len(set(depends)) != len(depends):
            problems.append((at, "dependsOn names a task twice"))
        if name in depends:
            problems.append((at, "a task cannot depend on itself"))
    known = set(names)
    graph = {}
    for task in tasks:
        if not isinstance(task, dict) or not isinstance(task.get("name"), str):
            continue
        depends = task.get("dependsOn")
        depends = depends if isinstance(depends, list) else []
        for dependency in depends:
            if isinstance(dependency, str) and dependency not in known:
                problems.append((f"{where}, task {task['name']!r}", f"dependsOn names {dependency!r}, which is not a task in this file"))
        graph[task["name"]] = [d for d in depends if isinstance(d, str) and d in known]
    # A cycle: walk each task's dependencies; a task that reaches itself is part of one.
    state = {}

    def visit(node, path):
        if state.get(node) == "done":
            return False
        if state.get(node) == "open":
            problems.append((f"{where}, task {node!r}", "dependsOn is a cycle: " + " → ".join(path + [node])))
            return True
        state[node] = "open"
        for dependency in graph.get(node, []):
            if visit(dependency, path + [node]):
                return True
        state[node] = "done"
        return False

    for node in graph:
        visit(node, [])
    return problems


def _credential_warnings(root, files):
    """One warning per file of ``files`` whose bytes look like they hold a credential (stardelt/stardelt#104)."""
    found = []
    for relative in files:
        try:
            text = (Path(root) / relative).read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        if PRIVATE_KEY.search(text):
            found.append((relative, "a private key"))
            continue
        match = SECRET.search(text)
        if match:
            found.append((relative, match.group(1).lower().replace("-", "_")))
    return [
        f"{relative}: looks like it holds {what}; a bundle file is delivered to every stage, so keep it in a Connection"
        for relative, what in found
    ]


def _trigger_problems(where, doc):
    """The loader's `spec.triggers` rules, offline: one entry, 1 to 10 tables, all|any."""
    triggers = doc.get("triggers")
    if triggers is None:
        return []
    if not isinstance(triggers, list) or len(triggers) != 1 or not isinstance(triggers[0], dict):
        return [(where, "triggers holds one entry today")]
    trigger = triggers[0]
    if set(trigger) - {"tablesUpdated", "mode"}:
        return [(where, "a trigger accepts only tablesUpdated and mode")]
    tables = trigger.get("tablesUpdated")
    if not isinstance(tables, list) or not 1 <= len(tables) <= 10:
        return [(where, "a trigger needs at least one table in tablesUpdated")]
    for table in tables:
        if not isinstance(table, str) or not TABLE.match(table):
            return [(where, f"trigger table {table!r} is not catalog.schema.table")]
    if trigger.get("mode", "all") not in ("all", "any"):
        return [(where, "mode must be all or any")]
    return []


def validate(directory, target=None):
    """Check the bundle in ``directory`` (and only ``target`` when given).

    Returns ``(problems, warnings, resolved)``: ``problems`` and ``warnings`` are lists (``(where, message)`` and
    sentences); ``resolved`` maps each checked target to ``(mode, [pipeline names])``.
    """
    root = Path(directory)
    problems, warnings, resolved = [], [], {}
    manifest_path = root / "bundle.yaml"
    if not manifest_path.is_file():
        return [(str(manifest_path), "no bundle.yaml here")], warnings, resolved
    try:
        manifest = yaml.safe_load(manifest_path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, OSError) as err:
        return [("bundle.yaml", f"cannot read it: {str(err).splitlines()[0]}")], warnings, resolved
    if not isinstance(manifest, dict):
        return [("bundle.yaml", "must be a mapping")], warnings, resolved
    for key in sorted(set(manifest) - KEYS):
        problems.append(("bundle.yaml", f"unknown key {key!r} (known: {', '.join(sorted(KEYS))})"))

    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    name, owner = head.get("name"), head.get("ownerGroup")
    if not (isinstance(name, str) and NAME.match(name)):
        problems.append(("bundle.name", "must be 3 to 40 characters: lower-case letters, digits and dashes"))
    if not (isinstance(owner, str) and GROUP.match(owner)):
        problems.append(("bundle.ownerGroup", "must be a group name"))

    variables = manifest.get("variables") or {}
    if not isinstance(variables, dict) or not all(VARIABLE.match(str(v)) and isinstance(d, (dict, type(None))) for v, d in variables.items()):
        problems.append(("variables", "must map names (lower-case, digits, underscore) to {default, description}"))
        variables = {}
    requires = manifest.get("requires") or {}
    connections = requires.get("connections", []) if isinstance(requires, dict) else None
    if not isinstance(connections, list) or not all(isinstance(c, str) and CONNECTION.match(c) for c in connections):
        problems.append(("requires.connections", "must be a list of connection names"))

    files = _files(root, manifest.get("files", []), "files", problems) if "files" in manifest else []
    if len(files) > MAX_FILES:
        problems.append(("files", f"more than {MAX_FILES} files"))
    warnings.extend(_credential_warnings(root, files))
    sources = _files(root, manifest.get("include"), "include", problems) if "include" in manifest else []
    if "include" not in manifest:
        problems.append(("include", "is required: the pipeline files of the bundle"))
    if "migrations" in manifest:
        _migrations(root, manifest["migrations"], problems)
    if "context" in manifest:
        _context_problems(manifest["context"], problems)
    if "evals" in manifest:
        _evals_problems(manifest["evals"], problems)
    if "dashboards" in manifest:
        _dashboard_folders(root, manifest["dashboards"], problems)

    targets = manifest.get("targets")
    if not isinstance(targets, dict) or not targets:
        problems.append(("targets", "must name at least one target"))
        return problems, warnings, resolved
    if target is not None and target not in targets:
        problems.append(("targets", f"no target named {target!r} (targets: {', '.join(targets)})"))
        return problems, warnings, resolved

    used = set()
    for tname, spec in targets.items():
        if target is not None and tname != target:
            continue
        where = f"targets.{tname}"
        spec = spec if isinstance(spec, dict) else {}
        for key in sorted(set(spec) - {"mode", "variables", "runAs", "drift", "onGateFail"}):
            problems.append((where, f"unknown key {key!r} (known: drift, mode, onGateFail, runAs, variables)"))
        mode = spec.get("mode")
        if mode not in MODES:
            problems.append((where, f"mode must be one of {', '.join(MODES)}"))
        if spec.get("drift", "warn") not in DRIFT:
            problems.append((where, f"drift must be one of {', '.join(DRIFT)}"))
        if spec.get("onGateFail", "none") not in GATE_FAIL:
            problems.append((where, f"onGateFail must be one of {', '.join(GATE_FAIL)}"))
        if spec.get("drift") == "heal" and mode != "development":
            problems.append((where, "drift: heal is only allowed on a development target"))
        tvars = spec.get("variables") or {}
        for v in tvars:
            if v not in variables:
                problems.append((where, f"variable {v!r} is not declared under variables"))
        run_as = spec.get("runAs")
        if mode == "production":
            if not (isinstance(run_as, str) and isinstance(owner, str) and re.match(rf"^pipeline-{re.escape(owner)}$", run_as)):
                problems.append((where, f"a production target needs runAs: pipeline-{owner or '<ownerGroup>'}"))
        values = {v: (d or {}).get("default") for v, d in variables.items() if (d or {}).get("default") is not None}
        values.update(tvars)
        names = []
        streams = []
        for relative in sources:
            text = (root / relative).read_text(encoding="utf-8")
            used.update(USE.findall(text))
            text = _substitute(text, values, problems, f"{relative} ({tname})")
            try:
                doc = apply.load(text)
            except apply.ApplyError as err:
                problems.append((f"{relative} ({tname})", str(err)))
                continue
            kind = doc.get("kind", "Pipeline")
            if kind not in KINDS:
                problems.append((f"{relative} ({tname})", f"kind must be one of {', '.join(KINDS)}"))
                continue
            if kind == "StreamApp":
                problems.extend(_stream_problems(f"{relative} ({tname})", doc, owner))
                streams.append(doc["name"])
                continue
            names.append(doc["name"])
            schedule = doc.get("schedule")
            if "schedule" in doc and not (
                isinstance(schedule, dict)
                and all(isinstance(schedule.get(key), str) and schedule[key].strip() for key in ("cron", "timezone"))
            ):
                problems.append(
                    (f"{relative} ({tname})", "schedule needs both cron and timezone (an IANA zone such as Europe/Berlin)")
                )
            problems.extend(_trigger_problems(f"{relative} ({tname})", doc))
            if "triggers" in doc and "schedule" in doc:
                problems.append(
                    (f"{relative} ({tname})", "a pipeline has schedule or triggers, not both")
                )
            if doc.get("ownerGroup", owner) != owner:
                problems.append((f"{relative} ({tname})", f"ownerGroup {doc['ownerGroup']!r} is not the bundle's group {owner!r}"))
            if "viewers" in doc:
                viewers = doc["viewers"]
                if (
                    not isinstance(viewers, list)
                    or len(viewers) > 8
                    or not all(isinstance(v, str) and GROUP.match(v) for v in viewers)
                ):
                    problems.append((f"{relative} ({tname})",
                                     "viewers must be a list of at most 8 group names (a published notebook's X-Stardelt-Viewers header holds 8)"))
            if "publish" in doc and doc["publish"] not in ("direct", "wap", "proposal"):
                problems.append((f"{relative} ({tname})", "publish must be direct, wap or proposal"))
            if doc.get("publish") in ("wap", "proposal"):
                tasks = doc.get("tasks") if isinstance(doc.get("tasks"), list) else []
                checked = any(
                    isinstance(task, dict)
                    and isinstance(task.get("quality"), dict)
                    and bool(task["quality"].get("checks"))
                    for task in tasks
                )
                writes = any(
                    isinstance(task, dict)
                    and bool(task.get("writes"))
                    and ("spark-pipeline" in task or "notebook" in task)
                    for task in tasks
                )
                if not (checked and writes):
                    problems.append(
                        (f"{relative} ({tname})",
                         "publish: wap needs a task list with a quality task that has a check and a spark-pipeline or notebook task with writes")
                    )
                elif any(
                    isinstance(task, dict)
                    and bool(task.get("writes"))
                    and ("sql" in task or "sqlFile" in task)
                    for task in tasks
                ):
                    problems.append(
                        (f"{relative} ({tname})",
                         "publish: wap moves main from the audit branch, so a sql task cannot declare writes: only a notebook or spark-pipeline task writes under wap")
                    )
            problems.extend(_wap_placeholder_problems(f"{relative} ({tname})", doc))
            if "dbt" in doc:
                problems.append((f"{relative} ({tname})", "a dbt run is a task: put it under tasks: with a name"))
            if "tasks" in doc:
                if [k for k in ("sql", "sqlFile", "notebook") if k in doc]:
                    problems.append(
                        (f"{relative} ({tname})", "give tasks, or one of sql, sqlFile or notebook — not both")
                    )
                problems.extend(_task_problems(f"{relative} ({tname})", doc["tasks"], files, root))
            else:
                given = [k for k in ("sql", "sqlFile", "notebook") if k in doc]
                if len(given) != 1:
                    problems.append((f"{relative} ({tname})", "give exactly one of sql, sqlFile or notebook"))
                if "sqlFile" in doc and doc["sqlFile"] not in files:
                    problems.append((f"{relative} ({tname})", f"sqlFile {doc['sqlFile']!r} is not among the bundle's files"))
                problems.extend(_notebook_problems(f"{relative} ({tname})", doc.get("notebook"), files))
        for dup in sorted({n for n in names if names.count(n) > 1}):
            problems.append((where, f"two pipeline files define {dup!r}"))
        for dup in sorted({n for n in streams if streams.count(n) > 1}):
            problems.append((where, f"two stream files define {dup!r}"))
        resolved[tname] = (mode, names)
    for v in sorted(set(variables) - used):
        warnings.append(f"variable {v!r} is declared but no pipeline file uses it")
    return problems, warnings, resolved


def _same_metric(have, body):
    """Whether a stored definition already says what the bundle says (no write needed)."""
    return (
        (have.get("description") or "") == body["description"]
        and (have.get("expression") or "") == body["expression"]
        and (have.get("timeColumn") or None) == (body["timeColumn"] or None)
        and list(have.get("dimensions") or []) == list(body["dimensions"])
    )


def _apply_metrics(nova, catalog, ns, tbl, wanted, check, table, rows, problems):
    """Create, replace or leave the table's metric definitions; appends to ``rows``/``problems``.

    Nova stores metrics, it never updates one: a definition whose words differ is deleted and
    created again, which is why a ``check`` row says ``would-replace``. A metric the bundle does
    not name is left alone, exactly as a guide is.
    """
    try:
        existing = nova.call(
            "metric_definitions_list",
            path={"ns": ns, "tbl": tbl},
            query={"catalog": catalog},
        )
    except api.StardeltApiError as err:
        problems.append((table, str(err)))
        return
    by_name = {(row.get("name") or ""): row for row in existing or []}
    for metric in wanted:
        body = {
            "name": metric["name"],
            "description": metric["description"],
            "expression": metric["expression"],
            "timeColumn": metric.get("timeColumn"),
            "dimensions": list(metric.get("dimensions") or []),
        }
        have = by_name.get(metric["name"])
        if have is not None and _same_metric(have, body):
            rows.append({"table": table, "metric": metric["name"], "action": "unchanged"})
            continue
        if check:
            rows.append({
                "table": table,
                "metric": metric["name"],
                "action": "would-replace" if have is not None else "would-create",
            })
            continue
        try:
            if have is not None:
                nova.call("metric_definitions_delete", path={"id": have["id"]})
            nova.call(
                "metric_definitions_create",
                path={"ns": ns, "tbl": tbl},
                query={"catalog": catalog},
                body=body,
            )
        except api.StardeltApiError as err:
            problems.append((f"{table} {metric['name']}", str(err)))
            continue
        rows.append({
            "table": table,
            "metric": metric["name"],
            "action": "replaced" if have is not None else "created",
        })


def context(nova, directory, check=False):
    """Apply the bundle's `context:` guides and metric definitions; answers ``(problems, rows)``.

    Each row is ``{"table", "action"}`` for a guide and ``{"table", "metric", "action"}`` for a
    metric, with action ``unchanged``, ``set``/``created``/``replaced``, or ``would-set``/
    ``would-create``/``would-replace`` (only with ``check``). A refused read or write is a problem
    and its table is not retried; the other tables are still visited.
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return [(str(root / "bundle.yaml"), f"cannot read it: {err}")], []
    if not isinstance(manifest, dict) or "context" not in manifest:
        return [("context", "the bundle has no `context:` block")], []
    problems = []
    _context_problems(manifest["context"], problems)
    if problems:
        return problems, []
    head = manifest.get("bundle")
    group = head.get("ownerGroup") if isinstance(head, dict) else None
    if not isinstance(group, str) or not group:
        return [("bundle.ownerGroup", "must be a group name, so a table with no owner can be claimed")], []
    rows = []
    for entry in manifest["context"]["tables"]:
        catalog, ns, tbl = entry["table"].split(".")
        guide = entry.get("guide")
        wanted = guide.strip() if isinstance(guide, str) else None
        try:
            doc = nova.call(
                "table_documentation_get",
                path={"ns": ns, "tbl": tbl},
                query={"catalog": catalog},
            )
        except api.StardeltApiError as err:
            problems.append((entry["table"], str(err)))
            continue
        if wanted is not None:
            if ((doc.get("guide") or "").strip()) == wanted:
                rows.append({"table": entry["table"], "action": "unchanged"})
            elif check:
                rows.append({"table": entry["table"], "action": "would-set"})
            else:
                body = {"guide": wanted}
                if not doc.get("owner"):
                    body["owner"] = group
                try:
                    nova.call(
                        "table_documentation_update",
                        path={"ns": ns, "tbl": tbl},
                        query={"catalog": catalog},
                        body=body,
                    )
                except api.StardeltApiError as err:
                    problems.append((entry["table"], str(err)))
                    continue
                rows.append({"table": entry["table"], "action": "set"})
        if "metrics" in entry:
            _apply_metrics(nova, catalog, ns, tbl, entry["metrics"], check, entry["table"], rows, problems)
    return problems, rows


def apply_evals(nova, directory, check=False):
    """Create or correct the bundle's ``evals:`` questions; ``(problems, rows)``.

    A question is matched by its trimmed text. A question the catalog stores under another
    owner group is a problem (the server would answer 403); two rows with the same question
    are a problem too, because the answer would be ambiguous. A row is
    ``{"question", "action"}`` with action ``unchanged``, ``created``/``corrected``, or
    ``would-create``/``would-update`` with ``check``.
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return [(str(root / "bundle.yaml"), f"cannot read it: {err}")], []
    if not isinstance(manifest, dict) or "evals" not in manifest:
        return [("evals", "the bundle has no `evals:` block")], []
    problems = []
    questions = _evals_problems(manifest["evals"], problems)
    if problems:
        return problems, []
    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    group = head.get("ownerGroup")
    if not isinstance(group, str) or not group:
        return [("bundle.ownerGroup", "must be a group name")], []
    catalog = manifest["evals"]["catalog"]
    try:
        stored = nova.call("catalog_eval_list", query={"catalog": catalog}) or []
    except api.StardeltApiError as err:
        return [("evals", str(err))], []
    by_question = {}
    duplicates = set()
    for row in stored:
        text = (row.get("question") or "").strip()
        if text in by_question:
            duplicates.add(text)
        by_question[text] = row
    rows = []
    for entry in questions:
        text = entry["question"]
        row = by_question.get(text)
        if text in duplicates:
            problems.append(("evals", f"the catalog stores {text!r} twice; correct the duplicate in Nova first"))
            continue
        if row is None:
            if check:
                rows.append({"question": text, "action": "would-create"})
                continue
            try:
                nova.call(
                    "catalog_eval_create",
                    query={"catalog": catalog},
                    body={"ownerGroup": group, "question": text, "expected": entry["expected"]},
                )
            except api.StardeltApiError as err:
                problems.append(("evals", f"{text}: {err}"))
                continue
            rows.append({"question": text, "action": "created"})
            continue
        if row.get("ownerGroup") != group:
            problems.append(("evals", f"{text!r} is owned by {row.get('ownerGroup')}, not {group}; only its group may correct it"))
            continue
        if row.get("expected") == entry["expected"]:
            rows.append({"question": text, "action": "unchanged"})
            continue
        if check:
            rows.append({"question": text, "action": "would-update"})
            continue
        try:
            nova.call(
                "eval_update",
                path={"id": row["id"]},
                body={"question": text, "expected": entry["expected"]},
            )
        except api.StardeltApiError as err:
            problems.append(("evals", f"{text}: {err}"))
            continue
        rows.append({"question": text, "action": "corrected"})
    return problems, rows


def _dashboard_folders(root, section, problems):
    """The dashboard folders ``dashboards:`` names, checked offline; appends problems."""
    if not isinstance(section, list) or not section:
        problems.append(("dashboards", "must be a list of folders, for example [dashboards/shop]"))
        return []
    if len(section) > MAX_DASHBOARD_FOLDERS:
        problems.append(("dashboards", f"more than {MAX_DASHBOARD_FOLDERS} folders"))
    folders = []
    for entry in section:
        if not isinstance(entry, str) or not entry:
            problems.append(("dashboards", "each entry must be a folder path"))
            continue
        relative = PurePosixPath(entry)
        if relative.is_absolute() or ".." in relative.parts:
            problems.append((entry, "a folder must stay inside the bundle (no absolute path, no ..)"))
            continue
        folder = root / relative
        if folder.is_symlink() or not folder.is_dir():
            problems.append((entry, "is not a directory in the bundle"))
            continue
        if not (folder / "metadata.yaml").is_file():
            problems.append((entry, "has no metadata.yaml; export the dashboard with `stardelt dashboards export`"))
            continue
        if not any((folder / "dashboards").glob("*.yaml")):
            problems.append((entry, "has no dashboards/*.yaml; is this a Superset export?"))
            continue
        if any(path.name == "databases" for path in folder.rglob("*")):
            problems.append((entry, "holds databases/; a bundle never stores the connection"))
            continue
        files = [p for p in folder.rglob("*") if p.is_file()]
        if len(files) > MAX_DASHBOARD_FILES:
            problems.append((entry, f"holds more than {MAX_DASHBOARD_FILES} files"))
            continue
        folders.append(relative.as_posix())
    return sorted(set(folders))


def import_dashboards(nova, directory, target, overwrite=False):
    """Import the dashboards folders ``dashboards:`` names for ``target``; ``(problems, rows)``.

    Each row is ``{"folder", "dashboards", "databases", "action"}`` with action ``imported``.
    A refused import is a problem and the other folders are still visited.
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return [(str(root / "bundle.yaml"), f"cannot read it: {err}")], []
    if not isinstance(manifest, dict) or "dashboards" not in manifest:
        return [("dashboards", "the bundle has no `dashboards:` block")], []
    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    name, group = head.get("name"), head.get("ownerGroup")
    if not (isinstance(name, str) and name) or not (isinstance(group, str) and group):
        return [("bundle", "bundle.name and bundle.ownerGroup are required")], []
    if target not in (manifest.get("targets") or {}):
        return [("targets", f"no target named {target!r}")], []
    problems = []
    folders = _dashboard_folders(root, manifest["dashboards"], problems)
    if problems:
        return problems, []
    from stardelt import dashboards as dashboard_files

    commit = _revision(root) or ""
    rows = []
    for folder in folders:
        try:
            answer = dashboard_files.import_folder(
                nova,
                root / folder,
                bundle=name,
                owner_group=group,
                target=target,
                commit=commit,
                overwrite=overwrite,
            )
        except (api.StardeltApiError, OSError, RuntimeError) as err:
            problems.append((folder, str(err)))
            continue
        count = len(list((root / folder / "dashboards").glob("*.yaml")))
        rows.append({
            "folder": folder,
            "dashboards": count,
            "databases": answer.get("databases") or [],
            "action": "imported",
        })
    return problems, rows


def apply_dashboards(nova, directory, target, stamp, prune=False, dry_run=False):
    """Import the bundle's ``dashboards:`` folders and prune the ones it dropped; ``(problems, rows)``.

    A bundle without a ``dashboards:`` block is unchanged (``([], [])``). ``dry_run`` writes
    nothing and answers ``would-import-dashboards`` per folder, one ``would-update-dashboards``
    per dashboard whose stored ``sha256`` differs from the folder's
    ``stardelt.dashboards.normalized_hash``, and, with ``prune``, one ``would-delete-dashboards``
    per dashboard of this bundle, group and target that no folder names any more. A real run
    imports every folder (``imported-dashboards``) and, after them, with ``prune`` deletes those
    stale dashboards (``deleted-dashboards``). A dashboard that belongs to another target is never
    deleted.
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return [(str(root / "bundle.yaml"), f"cannot read it: {err}")], []
    if not isinstance(manifest, dict) or "dashboards" not in manifest:
        return [], []
    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    group = head.get("ownerGroup")
    if not (isinstance(group, str) and group):
        return [("bundle", "bundle.ownerGroup is required")], []
    problems = []
    folders = _dashboard_folders(root, manifest["dashboards"], problems)
    if problems:
        return problems, []
    try:
        capability = nova.call("health") or {}
    except api.StardeltApiError:
        capability = {}
    if capability.get("superset") is False:
        return [
            (
                "dashboards",
                "this instance has no Superset starter; promote dashboards with your BI tool",
            )
        ], []
    bundle_name = stamp["bundle"]
    from stardelt import dashboards as dashboard_files

    titles, counts, folder_titles = set(), {}, {}
    for folder in folders:
        files = sorted((root / folder / "dashboards").glob("*.yaml"))
        counts[folder] = len(files)
        folder_titles[folder] = []
        for path in files:
            try:
                document = yaml.safe_load(path.read_text(encoding="utf-8"))
            except (OSError, yaml.YAMLError):
                document = None
            title = document.get("dashboard_title") if isinstance(document, dict) else None
            name = title if isinstance(title, str) and title else path.stem
            titles.add(name)
            folder_titles[folder].append(name)

    known = []
    if dry_run or prune:
        try:
            listed = nova.call(
                "dashboards_list", query={"bundle": bundle_name, "ownerGroup": group}
            ) or []
            known = [row for row in listed if row.get("target") == target]
        except api.StardeltApiError as err:
            if prune:
                return [("dashboards", str(err))], []

    def stale():
        """The dashboards of this bundle, group and target no folder names."""
        return [row for row in known if row.get("title") not in titles]

    if dry_run:
        rows = []
        if prune:
            rows += [
                {"action": "would-delete-dashboards", "name": row["title"], "id": row["id"], "kind": "Dashboard"}
                for row in stale()
            ]
        stored = {
            row.get("title"): row.get("sha256")
            for row in known
            if isinstance(row.get("title"), str)
        }
        for folder in folders:
            local = dashboard_files.normalized_hash(root / folder)
            for title in folder_titles[folder]:
                if stored.get(title) and stored[title] != local:
                    rows.append(
                        {
                            "action": "would-update-dashboards",
                            "name": title,
                            "kind": "Dashboard",
                        }
                    )
        rows += [
            {
                "action": "would-import-dashboards",
                "name": folder,
                "dashboards": counts[folder],
                "kind": "Dashboard",
            }
            for folder in folders
        ]
        return [], rows

    rows = []
    for folder in folders:
        try:
            answer = dashboard_files.import_folder(
                nova,
                root / folder,
                bundle=bundle_name,
                owner_group=group,
                target=target,
                commit=stamp.get("revision") or "",
                overwrite=True,
            )
        except (dashboard_files.UploadError, api.StardeltApiError) as err:
            return [(folder, str(err))], rows
        rows.append({
            "action": "imported-dashboards",
            "name": folder,
            "dashboards": counts[folder],
            "databases": answer.get("databases") or [],
            "kind": "Dashboard",
        })
    if prune:
        for row in stale():
            try:
                nova.call(
                    "dashboards_delete",
                    path={"id": row["id"]},
                    query={"bundle": bundle_name, "ownerGroup": group},
                )
            except api.StardeltApiError as err:
                problems.append((row["title"], str(err)))
                continue
            rows.append({"action": "deleted-dashboards", "name": row["title"], "id": row["id"], "kind": "Dashboard"})
    return problems, rows


def _slug(user):
    """A person's sign-in name as part of a pipeline name: lower-case letters, digits and single dashes.

    A federated deploy principal signs in as Keycloak's service account
    ``service-account-stardelt-deploy-<stage>`` (#57). ``service-account-`` is Keycloak's label for
    a client's credential, not part of the stage's name: dropping it keeps the development prefix
    inside Nova's 40-character rule.
    """
    name = re.sub(r"[^a-z0-9]+", "-", str(user or "").lower()).strip("-")
    return name.removeprefix("service-account-")


def render(directory, target, user=None, preview=None):
    """The pipelines of one target as the bodies ``pipelines_create`` takes: ``(problems, mode, specs)``.

    Everything ``validate`` checks is checked first. Then each pipeline file gets its variables, its ``sqlFile`` read
    into ``sql`` and the bundle's group as ``ownerGroup`` when it names none. A ``development`` target deploys under
    ``dev-<user>-<name>`` (two people can deploy one bundle side by side) and without a schedule (run it with
    ``stardelt run``); a ``production`` target deploys as written. With ``preview`` every name is prefixed with
    ``<preview>-`` instead and the schedule is removed too: one shared, pull-request-scoped copy. A notebook that is a
    file of the bundle stays ``notebook: {file: ...}`` here: ``deploy`` publishes it and pins the version. ``specs``
    is empty when there are problems. A file whose ``kind`` is not ``Pipeline`` (a ``StreamApp``) is not a pipeline
    spec: ``render_streams`` reads it.
    """
    problems, _, _ = validate(directory, target)
    if problems:
        return problems, None, []
    root = Path(directory)
    manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    chosen = manifest["targets"][target]
    mode = chosen["mode"]
    if mode == "development" and not _slug(user):
        return [(f"targets.{target}", "a development target needs the name of the person who deploys: sign in first")], mode, []
    owner = manifest["bundle"]["ownerGroup"]
    values = {v: (d or {}).get("default") for v, d in (manifest.get("variables") or {}).items() if (d or {}).get("default") is not None}
    values.update(chosen.get("variables") or {})
    specs = []
    for relative in _files(root, manifest["include"], "include", []):
        where = f"{relative} ({target})"
        doc = apply.load(_substitute((root / relative).read_text(encoding="utf-8"), values, [], where))
        if doc.get("kind", "Pipeline") != "Pipeline":
            continue
        doc.setdefault("ownerGroup", owner)
        if "sqlFile" in doc:
            doc["sql"] = (root / doc.pop("sqlFile")).read_text(encoding="utf-8")
        for task in doc.get("tasks") or []:
            if isinstance(task, dict) and "sqlFile" in task:
                task["sql"] = (root / task.pop("sqlFile")).read_text(encoding="utf-8")
            if isinstance(task, dict) and isinstance(task.get("spark-pipeline"), dict):
                graph = task["spark-pipeline"]
                if isinstance(graph.get("project"), str) and graph["project"]:
                    try:
                        graph["files"] = _spark_pipeline_files(root, graph["project"])
                    except apply.ApplyError as err:
                        problems.append((f"{where} ({task.get('name', '?')})", str(err)))
        apply.api_tasks(doc)
        if preview:
            # A preview is one shared, PR-scoped copy: its prefix replaces the dev-<user>- prefix,
            # so `_deployed` finds it by `preview` and a person's own dev pipelines never collide.
            doc["name"] = f"{preview}-{doc['name']}"
            doc.pop("schedule", None)   # a preview is a copy to look at; nothing may fire
            doc.pop("triggers", None)
            if len(doc["name"]) > 40:
                problems.append((where, f"the development name {doc['name']} is longer than 40 characters"))
        elif mode == "development":
            doc["name"] = f"dev-{_slug(user)}-{doc['name']}"
            doc.pop("schedule", None)
            doc.pop("triggers", None)
            if len(doc["name"]) > 40:
                problems.append((where, f"the development name {doc['name']} is longer than 40 characters"))
        specs.append(doc)
    return problems, mode, ([] if problems else specs)


def render_streams(directory, target, user=None, preview=None):
    """The stream apps of one target as the bodies ``streams_put`` takes: ``(problems, mode, specs)``.

    A ``development`` target deploys under ``dev-<user>-<name>``; with ``preview`` every name is prefixed with
    ``<preview>-`` instead; the ``kind`` key is dropped.
    """
    problems, _, _ = validate(directory, target)
    if problems:
        return problems, None, []
    root = Path(directory)
    manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    chosen = manifest["targets"][target]
    mode = chosen["mode"]
    if mode == "development" and not _slug(user):
        return [(f"targets.{target}", "a development target needs the name of the person who deploys: sign in first")], mode, []
    owner = manifest["bundle"]["ownerGroup"]
    values = {v: (d or {}).get("default") for v, d in (manifest.get("variables") or {}).items() if (d or {}).get("default") is not None}
    values.update(chosen.get("variables") or {})
    specs = []
    for relative in _files(root, manifest["include"], "include", []):
        where = f"{relative} ({target})"
        doc = apply.load(_substitute((root / relative).read_text(encoding="utf-8"), values, [], where))
        if doc.get("kind", "Pipeline") != "StreamApp":
            continue
        doc.pop("kind")
        doc.setdefault("ownerGroup", owner)
        if preview:
            doc["name"] = f"{preview}-{doc['name']}"
            if len(doc["name"]) > 40:
                problems.append((where, f"the development name {doc['name']} is longer than 40 characters"))
        elif mode == "development":
            doc["name"] = f"dev-{_slug(user)}-{doc['name']}"
            if len(doc["name"]) > 40:
                problems.append((where, f"the development name {doc['name']} is longer than 40 characters"))
        specs.append(doc)
    return problems, mode, ([] if problems else specs)


def _revision(root):
    """The commit ``root`` is at (40 hex digits, with ``-dirty`` appended when files under ``root`` have uncommitted
    changes, untracked ones included), or ``None`` when ``root`` is not in a Git checkout or ``git`` is not there."""
    def git(*args):
        done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, timeout=30, check=False)
        return done.stdout.strip() if done.returncode == 0 else None

    try:
        commit = git("rev-parse", "HEAD")
        if not commit or not re.fullmatch(r"[0-9a-f]{40,64}", commit):
            return None
        return commit + ("-dirty" if git("status", "--porcelain", "--", ".") else "")
    except (OSError, subprocess.SubprocessError):
        return None


def source_of(path):
    """Where ``path`` came from in Git: ``{repository, commit, path, clean}``, or ``None`` when
    it is not inside a Git checkout or git is not installed. ``commit`` is HEAD (40 to 64 hex),
    ``clean`` says this file has no uncommitted change, and ``path`` is relative to the
    repository root with ``/`` separators."""
    target = Path(path).resolve()

    def git(root, *args):
        done = subprocess.run(["git", "-C", str(root), *args], capture_output=True, text=True, timeout=30, check=False)
        return done.stdout.strip() if done.returncode == 0 else None

    try:
        root = git(target.parent, "rev-parse", "--show-toplevel")
        if not root:
            return None
        commit = git(root, "rev-parse", "HEAD")
        if not commit or not re.fullmatch(r"[0-9a-f]{40,64}", commit):
            return None
        repository = _repository(target.parent)
        if repository is None:
            return None
        relative = PurePosixPath(target.relative_to(root))
        status = git(root, "status", "--porcelain", "--", str(relative))
        if status is None:
            return None
        return {"repository": repository, "commit": commit, "path": str(relative), "clean": not status}
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _repository(root):
    """The web address of ``origin`` (``https://host/org/repo``), without user, token, port or ``.git``;
    ``None`` when there is no Git checkout, no ``origin``, or a URL this cannot read."""
    try:
        done = subprocess.run(["git", "-C", str(root), "remote", "get-url", "origin"],
                              capture_output=True, text=True, timeout=30, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    url = done.stdout.strip() if done.returncode == 0 else ""
    match = (re.fullmatch(r"[\w.-]+@([\w.-]+):([\w./-]+?)(?:\.git)?/?", url)
             or re.fullmatch(r"(?:ssh|https?)://(?:[^@/]+@)?([\w.-]+)(?::\d+)?/([\w./-]+?)(?:\.git)?/?", url))
    return f"https://{match.group(1)}/{match.group(2)}" if match else None


def provenance(directory, target, preview=None, expires_at=None):
    """What a deploy tells Nova about where its pipelines came from: ``{bundle, target[, revision][, repository][, preview, expiresAt]}``."""
    root = Path(directory)
    name = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))["bundle"]["name"]
    revision = _revision(root)
    repository = _repository(root)
    stamp = {"bundle": name, "target": target}
    if revision:
        stamp["revision"] = revision
    if repository:
        stamp["repository"] = repository
    if preview:
        stamp["preview"] = preview
        stamp["expiresAt"] = expires_at
    return stamp


def _deployed(nova, bundle_name, target, mode, user, preview=None):
    """The listed pipelines an earlier deploy of this bundle target left on the stage.

    Only a pipeline that carries the stamp of this bundle and this target counts (a pipeline made by hand,
    or by another bundle or target, never does). In a ``development`` target only the caller's own ones, the
    names that start with ``dev-<user>-``: two people deploy one bundle side by side. With ``preview`` the
    names that start with ``<preview>-`` instead: one shared, pull-request-scoped copy.
    """
    prefix = f"{preview}-" if preview else (f"dev-{_slug(user)}-" if mode == "development" else "")
    return [
        pipeline
        for pipeline in nova.call("pipelines_list")["pipelines"]
        if (pipeline.get("deployment") or {}).get("bundle") == bundle_name
        and (pipeline.get("deployment") or {}).get("target") == target
        and pipeline["name"].startswith(prefix)
    ]


MAX_PREVIEWS_PER_BUNDLE = 5
MAX_PREVIEWS = 20


def _preview_copies(nova):
    """Every preview copy on the stage, as ``{(bundle, preview, deployedBy)}``."""
    copies = set()
    pipelines = nova.call("pipelines_list")["pipelines"]
    _, streams = _listed(nova)
    for row in list(pipelines) + list(streams):
        deployment = row.get("deployment") or {}
        if deployment.get("preview"):
            copies.add((deployment.get("bundle"), deployment["preview"], deployment.get("deployedBy")))
    return copies


def _preview_refusal(copies, bundle_name, preview, user):
    """Why this deploy may not open a preview copy, or ``None`` when it may.

    ``copies`` is ``{(bundle, preview, deployedBy)}``. A deploy into a copy that already exists adds no
    copy and is never refused.
    """
    in_bundle = {p for (b, p, _) in copies if b == bundle_name}
    if preview in in_bundle:
        return None
    mine = sorted(p for (b, p, who) in copies if b == bundle_name and who == user)
    if len(mine) >= MAX_PREVIEWS_PER_BUNDLE:
        return (
            f"a bundle keeps at most {MAX_PREVIEWS_PER_BUNDLE} previews per person; this one already has "
            f"{len(mine)} of yours ({', '.join(mine)}): remove one with "
            f"`stardelt bundle destroy <dir> -t dev --preview <id>`"
        )
    all_copies = {(b, p) for (b, p, _) in copies}
    if len(all_copies) >= MAX_PREVIEWS:
        return (
            f"this stage already has {len(all_copies)} previews, the most it may hold: remove one with "
            f"`stardelt bundle destroy <dir> -t <target> --preview <id>`"
        )
    return None


def _listed(nova):
    """The caller's streams and the namespace they live in: ``(namespace, rows)``."""
    answer = nova.call("streams_list")
    return answer["namespace"], answer["streams"]


def _deployed_streams(rows, bundle_name, target, mode, user, preview=None):
    """The listed streams an earlier deploy of this bundle target left on the stage."""
    prefix = f"{preview}-" if preview else (f"dev-{_slug(user)}-" if mode == "development" else "")
    return [
        stream
        for stream in rows
        if (stream.get("deployment") or {}).get("bundle") == bundle_name
        and (stream.get("deployment") or {}).get("target") == target
        and stream["name"].startswith(prefix)
    ]


def _stale(nova, bundle_name, target, mode, user, keep, preview=None):
    """The pipelines an earlier deploy of this bundle target left that the bundle no longer names, as ``(namespace, name)``."""
    return [(p["namespace"], p["name"]) for p in _deployed(nova, bundle_name, target, mode, user, preview=preview) if p["name"] not in keep]


def _lines(value):
    """A field of a pipeline document as lines: a statement as it is, anything else as YAML."""
    if value is None:
        return []
    if isinstance(value, str):
        return value.splitlines()
    return yaml.dump(value, Dumper=apply._BlockDumper, sort_keys=False, allow_unicode=True, default_flow_style=False).splitlines()


def _diffs(nova, specs, results):
    """``{name: text}``: for each ``would-update`` pipeline, a unified diff of every field Nova says would change.

    ``deployment`` (the stamp: the commit changes with every deploy) is not shown. A pipeline whose deployed document
    cannot be read gets one sentence instead of a diff.
    """
    wanted = [r for r in results if r.get("action") == "would-update" and set(r.get("changes", [])) - {"deployment"}]
    if not wanted:
        return {}
    namespaces = {p["name"]: p["namespace"] for p in nova.call("pipelines_list")["pipelines"]}
    new_documents = {spec["name"]: spec for spec in specs}
    found = {}
    for result in wanted:
        name = result["name"]
        try:
            old_document = nova.call("pipelines_spec", path={"namespace": namespaces[name], "name": name})["document"]
        except (KeyError, api.StardeltApiError) as err:
            found[name] = f"{name}: the difference is not available ({err})"
            continue
        parts = []
        for change in result["changes"]:
            if change == "deployment":
                continue
            key = "sql" if change == "statement" else change
            parts += difflib.unified_diff(
                _lines(old_document.get(key)),
                _lines(new_documents[name].get(key)),
                fromfile=f"{name} {key} (deployed)",
                tofile=f"{name} {key} (bundle)",
                lineterm="",
                n=2,
            )
        found[name] = "\n".join(parts)
    return found


def _drift_mode(directory, target):
    """What the target says to do about a pipeline someone changed after its last deploy: ``warn`` (default),
    ``block``, or ``heal`` (a development target re-applies over the change)."""
    manifest = yaml.safe_load((Path(directory) / "bundle.yaml").read_text(encoding="utf-8"))
    return ((manifest.get("targets") or {}).get(target) or {}).get("drift", "warn")


def _on_gate_fail(directory, target):
    """What a failed smoke gate does: ``none`` (default) leaves the stage as deployed, ``rollback``
    replays the newest applied deployment of the same bundle and target."""
    manifest = yaml.safe_load((Path(directory) / "bundle.yaml").read_text(encoding="utf-8"))
    return ((manifest.get("targets") or {}).get(target) or {}).get("onGateFail", "none")


def target_values(directory, target):
    """The variable values a target deploys with: every default, then the target's overrides."""
    manifest = yaml.safe_load((Path(directory) / "bundle.yaml").read_text(encoding="utf-8"))
    chosen = (manifest.get("targets") or {}).get(target) or {}
    values = {
        v: (d or {}).get("default")
        for v, d in (manifest.get("variables") or {}).items()
        if (d or {}).get("default") is not None
    }
    values.update(chosen.get("variables") or {})
    return values


def production_catalogs(nova):
    """The catalogs the platform marks `stardelt.io/environment: production` (#103 S2)."""
    answer = nova.call("catalogs_list") or {}
    rows = answer.get("catalogs") if isinstance(answer, dict) else answer
    return {
        row["name"]
        for row in rows or []
        if isinstance(row, dict) and row.get("name") and row.get("environment") == "production"
    }


def _migration_files(directory, target):
    """The bundle's migrations for ``target``: ``(problems, catalog, files)``; ``files`` is empty when it has none."""
    root = Path(directory)
    manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    if "migrations" not in manifest:
        return [], None, []
    problems = []
    files = _migrations(root, manifest["migrations"], problems)
    catalog = (manifest["migrations"] or {}).get("catalog") if isinstance(manifest.get("migrations"), dict) else None
    return problems, catalog, ([] if problems else files)


def _migration_plan(nova, target, catalog, files):
    """The ``migrations_plan`` answer as result rows and the plan id: ``(problems, rows, plan_id)``."""
    try:
        answer = nova.call("migrations_plan", body={"catalog": catalog, "target": target, "files": files})
    except api.StardeltApiError as err:
        return [(target, f"migrations: {err}")], [], ""
    if not answer["ok"]:
        return [(target, f"migrations: {message}") for message in answer["errors"]], [], ""
    rows = []
    for planned in answer["files"]:
        if planned["status"] == "applied":
            rows.append({"action": "migration-in-ledger", "name": planned["name"], "kind": "Migration"})
        else:
            row = {"action": "would-apply-migration", "name": planned["name"], "class": planned["class"], "kind": "Migration"}
            if planned["class"] == "breaking":
                sql = next((f["sql"] for f in files if f["name"] == planned["name"]), "")
                impact = _impact(nova, catalog, sql)
                if impact is not None:
                    row["impact"] = impact
            rows.append(row)
    return [], rows, answer.get("planId", "")


def _impact(nova, catalog, sql):
    """The table a breaking migration changes and its downstream closure, or ``None``.

    ``sql`` is the file's text. The first ``DROP TABLE``/``TRUNCATE TABLE``/``ALTER TABLE`` that
    names an unquoted table is used; a one-part name cannot be resolved without a schema, so it
    draws no line. The count is Nova's ``impact.downstream`` (nova#646 L8a): every visible table
    downstream at any number of steps in the last 30 days. An unanswerable lineage call leaves the
    plan exactly as it was: a plan must not fail because lineage is unavailable.
    """
    match = CHANGE.search(sql or "")
    if match is None:
        return None
    name = (match.group(1) or match.group(2) or "").strip(".")
    parts = name.split(".")
    if len(parts) == 2:
        parts = [catalog] + parts
    if len(parts) != 3 or not all(parts):
        return None
    table = ".".join(parts)
    try:
        answer = lineage.graph(nova, table, depth=1, days=30)
    except (api.StardeltApiError, lineage.TableRefError):
        return None
    impact = answer.get("impact") or {}
    downstream = impact.get("downstream")
    if not isinstance(downstream, int):
        return None
    return {"table": table, "downstream": downstream, "downstreamJobs": impact.get("downstreamJobs", 0)}


def _notebook_slots(spec):
    """Every notebook of ``spec`` that is a file of the bundle, as ``(slot, notebook)``: ``slot`` is ``None`` for
    the pipeline's own ``notebook:`` and the task's index for ``tasks[i].notebook`` (#1740)."""
    slots = []
    top = spec.get("notebook")
    if isinstance(top, dict) and "file" in top:
        slots.append((None, top))
    for index, task in enumerate(spec.get("tasks") or []):
        notebook = task.get("notebook") if isinstance(task, dict) else None
        if isinstance(notebook, dict) and "file" in notebook:
            slots.append((index, notebook))
    return slots


def _publish(nova, directory, spec, notebook, dry_run):
    """The answer of ``notebooks_publish`` for the notebook file of ``spec``; with ``dry_run`` Nova only says what a
    publish would do (``unchanged``) and stores nothing. Nova's own sentence is the ``ApplyError`` when it refuses."""
    file = notebook["file"]
    try:
        document = json.loads((Path(directory) / file).read_text(encoding="utf-8"))
    except ValueError as err:
        raise apply.ApplyError(f"{spec['name']}: {file} is not a notebook: {err}") from err
    source = source_of(Path(directory) / file)
    headers = {"X-Stardelt-Source": json.dumps(source)} if source is not None else None
    viewers = spec.get("viewers") or []
    if viewers:
        headers = {**(headers or {}), "X-Stardelt-Viewers": json.dumps(viewers)}
    try:
        return nova.call(
            "notebooks_publish",
            path={"group": spec["ownerGroup"], "name": PurePosixPath(file).name},
            query={"dryRun": True} if dry_run else None,
            body=document,
            headers=headers,
        )
    except api.StardeltApiError as err:
        raise apply.ApplyError(f"{spec['name']}: {file}: {err}") from err


def _pinned(spec, slot, notebook, answer):
    """``spec`` with the notebook file ``notebook`` replaced by the version ``answer`` names: ``{name, objectVersion[, params]}``.

    ``slot`` is ``None`` for the pipeline's own ``notebook:``, else the index of ``tasks[slot]`` (#1740).
    """
    pinned = {"name": PurePosixPath(notebook["file"]).name, "objectVersion": answer["objectVersion"]}
    if notebook.get("params"):
        pinned["params"] = notebook["params"]
    if notebook.get("connection"):
        pinned["connection"] = notebook["connection"]
    if slot is None:
        return {**spec, "notebook": pinned}
    tasks = list(spec["tasks"])
    tasks[slot] = {**tasks[slot], "notebook": pinned}
    return {**spec, "tasks": tasks}


def _python_slots(spec):
    """Every ``python: {file}`` task of ``spec``, as ``(task index, python)``."""
    slots = []
    for index, task in enumerate(spec.get("tasks") or []):
        python = task.get("python") if isinstance(task, dict) else None
        if isinstance(python, dict) and "file" in python:
            slots.append((index, python))
    return slots


def _publish_python(nova, directory, spec, python, dry_run):
    """The answer of ``notebooks_publish`` for one ``.py`` file: its text as the JSON string body
    the client sends, no parse and no parameters."""
    file = python["file"]
    text = (Path(directory) / file).read_text(encoding="utf-8")
    source = source_of(Path(directory) / file)
    headers = {"X-Stardelt-Source": json.dumps(source)} if source is not None else None
    try:
        return nova.call(
            "notebooks_publish",
            path={"group": spec["ownerGroup"], "name": PurePosixPath(file).name},
            query={"dryRun": True} if dry_run else None,
            body=text,
            headers=headers,
        )
    except api.StardeltApiError as err:
        raise apply.ApplyError(f"{spec['name']}: {file}: {err}") from err


def _pinned_python(spec, index, python, answer):
    """``spec`` with ``tasks[index].python`` replaced by ``{file, objectVersion[, params]}``."""
    pinned = {"file": PurePosixPath(python["file"]).name, "objectVersion": answer["objectVersion"]}
    if python.get("params"):
        pinned["params"] = python["params"]
    tasks = list(spec["tasks"])
    tasks[index] = {**tasks[index], "python": pinned}
    return {**spec, "tasks": tasks}


class _CappedBytesIO(io.BytesIO):
    """Holds the compressed archive, refusing the byte that would pass the cap: nothing buffers past 20 MiB."""

    def __init__(self, limit, message):
        super().__init__()
        self._limit = limit
        self._message = message

    def write(self, data):
        written = super().write(data)
        if self.tell() > self._limit:
            raise apply.ApplyError(self._message)
        return written


def _dbt_archive(directory, project):
    """One bundle project as ``(archive bytes, sha256)``: a reproducible ``<name>.tar.gz`` (#1894 B).

    Every member is added in sorted relative order with a zeroed mtime, uid, gid and owner names, and gzip
    writes no timestamp, so the same tree gives the same bytes on every machine and every run: that is what
    makes Nova's ``unchanged`` answer and the deployment record's sha256 meaningful.
    """
    base = Path(directory) / project
    if not (base / "dbt_project.yml").is_file():
        raise apply.ApplyError(f"the dbt project {project}/ has no dbt_project.yml")
    entries = _dbt_tree(directory, project)
    buffer = _CappedBytesIO(MAX_DBT_ARCHIVE_BYTES, "a dbt project archive must be 20 MiB or smaller")
    with gzip.GzipFile(fileobj=buffer, mode="wb", mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive:
            for relative, path in entries:
                info = tarfile.TarInfo(relative)
                info.size = path.stat().st_size
                info.mtime = 0
                info.uid = 0
                info.gid = 0
                info.uname = ""
                info.gname = ""
                info.mode = 0o644
                with path.open("rb") as handle:
                    archive.addfile(info, handle)
    data = buffer.getvalue()
    return data, hashlib.sha256(data).hexdigest()


def _dbt_slots(spec):
    """Every ``dbt: {project: '<name>/'}`` task of ``spec``, as ``(task index, dbt)``."""
    slots = []
    for index, task in enumerate(spec.get("tasks") or []):
        dbt = task.get("dbt") if isinstance(task, dict) else None
        if isinstance(dbt, dict) and isinstance(dbt.get("project"), str) and DBT_PROJECT_DIR.match(dbt["project"]):
            slots.append((index, dbt))
    return slots


def _publish_dbt(nova, directory, spec, dbt, dry_run):
    """The answer of ``pipeline_files_publish`` for one bundle project: its archive, to the pipeline-files route.

    The group is ``spec['ownerGroup']``; a refusal is an ``apply.ApplyError`` that names the pipeline and the archive.
    """
    name = dbt["project"].rstrip("/")
    archive, _ = _dbt_archive(directory, name)
    group = spec["ownerGroup"]
    try:
        return nova.upload(
            f"/api/pipeline-files/{quote(group, safe='')}/{quote(name + '.tar.gz', safe='')}",
            archive,
            "application/gzip",
            query={"dryRun": True} if dry_run else None,
        )
    except api.StardeltApiError as err:
        raise apply.ApplyError(f"{spec['name']}: {group}/{name}.tar.gz: {err}") from err


def _pinned_dbt(spec, index, dbt, answer):
    """``spec`` with ``tasks[index].dbt`` pinned to the archive's version and sha256."""
    pinned = {
        **dbt,
        "project": dbt["project"].rstrip("/"),
        "projectVersion": answer["objectVersion"],
        "projectSha256": answer["sha256"],
    }
    tasks = list(spec["tasks"])
    tasks[index] = {**tasks[index], "dbt": pinned}
    return {**spec, "tasks": tasks}


def _source_label(spec, source_kind, slot, source):
    """The plan row's file for one published source: the archive for a dbt project, else the file's name."""
    if source_kind == "dbt":
        return f"{spec['ownerGroup']}/{source['project'].rstrip('/')}.tar.gz"
    return f"{spec['ownerGroup']}/{PurePosixPath(source['file']).name}"


def _pinned_any(spec, source_kind, slot, source, answer):
    """``spec`` with the source at ``slot`` pinned to ``answer``: a notebook, a ``.py`` file or a dbt project."""
    if source_kind == "notebook":
        return _pinned(spec, slot, source, answer)
    if source_kind == "python":
        return _pinned_python(spec, slot, source, answer)
    return _pinned_dbt(spec, slot, source, answer)


def _blocked(target, names):
    """The refusals of a ``drift: block`` target for the pipelines in ``names``."""
    return [
        (target, f"{name} was changed after its last deploy and this target says drift: block; look at the change, then pass --accept-drift to overwrite it")
        for name in sorted(names)
    ]


def _dbt_archive_digests(root, manifest):
    """One ``{path, sha256}`` per dbt project a pipeline of the bundle declares with ``<name>/``, sorted by path.

    It reads the same included files ``validate`` does, so ``dbt.yaml`` and a ``tasks:`` list both count. A
    project named through a ``${var…}`` does not match the pattern and is not collected (the substitution is
    target-specific); its bytes are still named by the pipeline's pinned ``projectSha256`` in the deployment
    record's resources.
    """
    root = Path(root)
    projects = set()
    for relative in _files(root, manifest.get("include") or [], "include", []):
        try:
            document = yaml.safe_load((root / relative).read_text(encoding="utf-8"))
        except yaml.YAMLError:
            continue
        tasks = document.get("tasks") if isinstance(document, dict) else None
        for task in tasks if isinstance(tasks, list) else []:
            dbt = task.get("dbt") if isinstance(task, dict) else None
            project = dbt.get("project") if isinstance(dbt, dict) else None
            if isinstance(project, str) and DBT_PROJECT_DIR.match(project):
                projects.add(project.rstrip("/"))
    entries = []
    for project in sorted(projects):
        if not (root / project / "dbt_project.yml").is_file():
            continue
        try:
            sha = _dbt_archive(root, project)[1]
        except apply.ApplyError:
            # The plan already refuses this project and prints that problem; a table of files cannot carry it.
            continue
        entries.append({"path": f"{project}.tar.gz", "sha256": sha})
    return sorted(entries, key=lambda entry: entry["path"])


def _digests(directory):
    """The bundle's own content as ``[{path, sha256}]``: every file under ``include:`` and ``files:``, plus one
    ``<name>.tar.gz`` per dbt project a pipeline declares, relative to the bundle directory, sorted by path.
    A deployment record keeps them so it says which content produced the documents it stored (#102, #104,
    #1894 B)."""
    root = Path(directory)
    manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    paths = sorted(set(_files(root, manifest.get("include") or [], "include", []))
                   | set(_files(root, manifest.get("files") or [], "files", [])))
    entries = [{"path": relative, "sha256": hashlib.sha256((root / relative).read_bytes()).hexdigest()}
               for relative in paths]
    entries += _dbt_archive_digests(root, manifest)
    return sorted(entries, key=lambda entry: entry["path"])


def plan_files(nova, directory, target):
    """The bundle's files, their sha256, and how each compares with the newest applied deployment of this bundle and
    target (stardelt/stardelt#104): ``(files, note)``.

    Each file is ``{"path", "sha256", "state"}`` with ``state`` one of ``new`` (the record does not name it),
    ``changed`` (the record names another sha256) or ``unchanged``. No applied record means every file is ``new``.
    When the record cannot be read, no file carries a ``state`` and ``note`` is the sentence to print. Writes
    nothing.
    """
    files = _digests(directory)
    root = Path(directory)
    manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    name = manifest["bundle"]["name"]
    try:
        rows = nova.call("deployments_list", query={"bundle": name, "target": target}) or []
    except api.StardeltApiError as err:
        return files, f"could not read the deployment record, so no file is compared: {err}"
    recorded = next((row for row in rows if row.get("status") == "applied"), None)
    if recorded is None:
        return [{**file, "state": "new"} for file in files], ""
    before = {entry.get("path"): entry.get("sha256") for entry in recorded.get("files") or []}
    return [
        {
            **file,
            "state": (
                "unchanged" if before.get(file["path"]) == file["sha256"]
                else "changed" if file["path"] in before
                else "new"
            ),
        }
        for file in files
    ], ""


def _record_at(nova, owner, stamp, target, status, touched, resources=(), files=(), previous_deployment_id=None, plan_id=None):
    """Record one deploy (``deployments_record``) for ``owner``: the row on success, or a ``not-recorded`` row.

    ``resources`` is the rendered list of documents — the pipelines and the StreamApps — the deploy applied,
    empty for a failed deploy; the record keeps them so a rollback can replay them. ``files`` is the same
    for the bundle's own files (``_digests``): which content the documents were built from.
    ``previous_deployment_id`` is the deployment a rollback replayed, ``None`` for a deploy that was not one.
    ``plan_id`` is the ``planId`` of the plan the deploy followed (``deployments_plan``), ``None`` when
    there was no plan.

    A record that cannot be written never fails the deploy: the caller prints the reason and keeps
    the exit code it already has.
    """
    try:
        answer = nova.call("deployments_record", body={
            "bundle": stamp["bundle"],
            "ownerGroup": owner,
            "target": target,
            "revision": stamp.get("revision"),
            "repository": stamp.get("repository"),
            "status": status,
            "pipelines": touched,
            "resources": list(resources),
            "files": list(files),
            "previousDeploymentId": previous_deployment_id,
            "planId": plan_id,
        })
    except api.StardeltApiError as err:
        return {"action": "not-recorded", "reason": str(err)}
    return {"action": "recorded", "id": answer["id"]}


def _record(nova, stamp, directory, target, status, touched, resources=(), plan_id=None):
    """Record one deploy of the bundle in ``directory``: the owner group comes from its ``bundle.yaml``."""
    owner = yaml.safe_load((Path(directory) / "bundle.yaml").read_text(encoding="utf-8"))["bundle"]["ownerGroup"]
    return _record_at(nova, owner, stamp, target, status, touched, resources, _digests(directory), plan_id=plan_id)


def _touched(nova, specs, done, stale):
    """What this deploy wrote, with each pipeline's namespace: the record's ``pipelines`` field."""
    if not specs and not stale:
        return []
    spaces = {p["name"]: p["namespace"] for p in nova.call("pipelines_list")["pipelines"]}
    touched = []
    for spec in specs:
        row = next((r for r in done if r["name"] == spec["name"] and r["action"] in ("created", "updated", "unchanged")), None)
        if row is not None and spec["name"] in spaces:
            touched.append({"namespace": spaces[spec["name"]], "name": spec["name"], "action": row["action"]})
    for space, name in stale:
        touched.append({"namespace": space, "name": name, "action": "deleted"})
    return touched


def deploy(nova, directory, target, dry_run=False, prune=False, accept_drift=False, diff=False, allow_breaking=False, smoke=None, smoke_timeout=None, preview=None, ttl=None, adopt=()):
    """Plan, then (unless ``dry_run``) deploy ``target``: ``(problems, results)``.

    ``nova`` is a ``stardelt.api.Client``. Every pipeline is first checked by Nova (``pipelines_validate``, the
    ``--dry-run`` of ``apply``); when anything is refused nothing is written and the refusals are the problems.
    ``results`` are the answers of ``apply``: ``would-create`` / ``would-update`` for a plan, ``created`` /
    ``updated`` for a deploy. With ``prune`` a pipeline an earlier deploy of this bundle target stamped and the bundle no
    longer names is listed as ``would-delete`` and, in a real deploy, removed (``deleted``) after everything else
    succeeded. Every pipeline carries the bundle's name, the target and the Git commit of the bundle
    directory (``provenance``), which Nova stamps on it. Every deploy is recorded once in Nova's deployment record
    (``deployments_record``: the bundle, the target, the commit, the caller and the rendered documents — the
    pipelines and the StreamApps — it wrote); the record carries
    the ``planId`` of the plan the deploy asked Nova for before writing (``deployments_plan``), so the row names the set
    that was checked. A Nova without that route (404) deploys as before and says so on stderr. A deploy whose
    record cannot be written still succeeds and prints ``{"action": "not-recorded", "reason": …}``. A write that fails
    after an earlier one returns the rows already written and the sentence, and records a row with status `failed` —
    a deploy that did not finish is not recorded as applied. Only ``--prune``
    removes a pipeline the bundle no longer names. A ``production`` target also refuses a bundle directory whose Git revision carries
    uncommitted changes (``-dirty``); a ``development`` target still records it. A ``development`` target whose
    variables name a catalog the platform marks ``stardelt.io/environment: production`` is refused before anything is
    written (#103). A target with ``drift: block``
    refuses, for a plan and a deploy alike, a pipeline someone changed
    after its last deploy (``modified``) unless ``accept_drift``; the default ``warn`` only reports it. With ``diff`` each
    ``would-update`` (and ``updated``) result carries a ``diff`` text: what Nova would change, field by field.
    ``--prune`` removes the pipelines and the stream apps of this bundle and target that the bundle no
    longer names; a refused delete stops the deploy with its sentence. ``smoke`` names one pipeline of
    the bundle (with or without the ``dev-<user>-`` prefix); after the writes it is run and waited
    for, and a run that does not end ``success`` records the deploy as ``failed`` and is a problem.
    ``smoke_timeout`` (seconds, default no limit) gives up waiting, which does not stop the run.
    A target with ``onGateFail: rollback`` replays its newest applied deployment when the gate
    fails, through Nova's rollback route, and the problem names both deployment ids.
    ``preview`` prefixes every rendered name with ``<preview>-`` instead of ``dev-<user>-`` and
    removes its schedule; only a development target accepts it. A pipeline an earlier Nova or
    ``stardelt apply`` created is refused unless ``--adopt <name>`` names it; the row then says ``adopted`` and
    the deploy stamps it. With ``preview`` the stamp also names the preview and the moment it is due
    (``ttl`` days, default 7, at most 30).
    """
    if ttl is not None and preview is None:
        return [(target, "a ttl is only meaningful with --preview")], []
    ttl = 7 if ttl is None else ttl
    if preview is not None and not 1 <= ttl <= 30:
        return [(target, "a preview's --ttl is 1 to 30 days")], []
    user = nova.me().get("user")
    problems, mode, specs = render(directory, target, user, preview)
    if problems:
        return problems, []
    gate_fail = _on_gate_fail(directory, target)
    if preview and mode != "development":
        return [(target, "a preview is only allowed on a development target")], []
    migration_problems, migration_catalog, migration_files = _migration_files(directory, target)
    if migration_problems:
        return migration_problems, []
    expires_at = None
    if preview:
        expires_at = (datetime.now(timezone.utc) + timedelta(days=ttl)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
    stamp = provenance(directory, target, preview, expires_at)
    if preview:
        refusal = _preview_refusal(_preview_copies(nova), stamp["bundle"], preview, user)
        if refusal:
            return [(target, refusal)], []
    if mode == "production" and str(stamp.get("revision") or "").endswith("-dirty"):
        return [(target, f"a production target cannot deploy from a tree with uncommitted changes (the revision would read {stamp['revision']}): commit or stash them, or deploy a development target")], []
    if mode == "development":
        production = production_catalogs(nova)
        named = sorted(
            value
            for value in target_values(directory, target).values()
            if isinstance(value, str) and value in production
        )
        if named:
            return [
                (
                    target,
                    f"a development target may not name the production catalog {named[0]!r}: deploy a production target, or point this target at a development catalog",
                )
            ], []
    specs = [{**spec, "provenance": stamp} for spec in specs]
    stream_problems, _, stream_specs = render_streams(directory, target, user, preview)
    if stream_problems:
        return stream_problems, []
    stream_specs = [{**spec, "provenance": stamp} for spec in stream_specs]
    migration_problems, migration_rows, migration_plan_id = (
        _migration_plan(nova, target, migration_catalog, migration_files) if migration_files else ([], [], "")
    )
    if migration_problems:
        return migration_problems, []
    if preview:
        pending = [row["name"] for row in migration_rows if row.get("action") == "would-apply-migration"]
        if pending:
            return [
                (
                    target,
                    f"a preview cannot apply this target's migrations ({', '.join(pending)}): "
                    "they change tables outside the preview; deploy the target without --preview first",
                )
            ], []
    results, refused, changed_by_hand, unpublished = list(migration_rows), [], set(), []
    for position, spec in enumerate(specs):
        slots = _notebook_slots(spec)
        python_slots = _python_slots(spec)
        dbt_slots = _dbt_slots(spec)
        if slots or python_slots or dbt_slots:
            answers = []
            try:
                for slot, notebook in slots:
                    answers.append(("notebook", slot, notebook, _publish(nova, directory, spec, notebook, dry_run=True)))
                for index, python in python_slots:
                    answers.append(("python", index, python, _publish_python(nova, directory, spec, python, dry_run=True)))
                for index, dbt in dbt_slots:
                    answers.append(("dbt", index, dbt, _publish_dbt(nova, directory, spec, dbt, dry_run=True)))
            except apply.ApplyError as err:
                refused.append((target, str(err)))
                continue
            if any(not answer["unchanged"] for _, _, _, answer in answers):
                # There is no version to pin yet, so Nova cannot check this pipeline: a deploy publishes first.
                unpublished.append(position)
                for source_kind, slot, source, answer in answers:
                    if answer["unchanged"]:
                        continue
                    results.append({"action": "would-publish", "name": spec["name"], source_kind: _source_label(spec, source_kind, slot, source), "kind": "Pipeline"})
                continue
            for source_kind, slot, source, answer in answers:
                specs[position] = spec = _pinned_any(spec, source_kind, slot, source, answer)
        try:
            results.append({**apply.apply(nova, spec, dry_run=True), "kind": "Pipeline"})
        except apply.ApplyError as err:
            refused.append((target, str(err)))
        else:
            if results[-1].get("modified"):
                changed_by_hand.add(spec["name"])
            if results[-1].get("adopt") and spec["name"] in adopt:
                results[-1]["adopted"] = True
    adoptable = {row["name"] for row in results if row.get("adopt")}
    unknown = sorted(set(adopt) - adoptable)
    refused += [(target, f"--adopt {name}: nothing in this bundle would adopt that pipeline") for name in unknown]
    missing = sorted(adoptable - set(adopt))
    refused += [(target, f"{name} was made in Nova, not by a bundle; pass --adopt {name} to take it over") for name in missing]
    stream_rows = []
    namespace, listed = _listed(nova) if (stream_specs or prune) else ("", [])
    existing = {stream["name"]: stream for stream in listed}
    for position, spec in enumerate(stream_specs):
        verdict = nova.call("streams_validate", body=spec)
        if not verdict["ok"]:
            refused.append((target, f"{spec['name']}: {verdict['errors'][0]['message']}"))
            continue
        if (existing.get(spec["name"], {}).get("deployment") or {}).get("modified"):
            changed_by_hand.add(spec["name"])
        stream_rows.append({
            "action": "would-update" if spec["name"] in existing else "would-create",
            "name": spec["name"],
            "position": position,
            "kind": "StreamApp",
        })
    if changed_by_hand and not accept_drift and _drift_mode(directory, target) == "block":
        refused += _blocked(target, changed_by_hand)
    diffs = _diffs(nova, specs, results) if diff else {}
    results = [{**r, "diff": diffs[r["name"]]} if diffs.get(r["name"]) else r for r in results]
    results += [{k: v for k, v in row.items() if k != "position"} for row in stream_rows]
    stale = _stale(nova, stamp["bundle"], target, mode, user, {spec["name"] for spec in specs}, preview=preview) if prune else []
    stale_streams = []
    if prune:
        kept = {spec["name"] for spec in stream_specs}
        stale_streams = [
            (namespace, stream["name"])
            for stream in _deployed_streams(listed, stamp["bundle"], target, mode, user, preview=preview)
            if stream["name"] not in kept
        ]
    results += [{"action": "would-delete", "name": name, "kind": "Pipeline"} for _, name in stale]
    results += [{"action": "would-delete", "name": name, "kind": "StreamApp"} for _, name in stale_streams]
    plan_dashboards, dashboard_plan = apply_dashboards(nova, directory, target, stamp, prune=prune, dry_run=True)
    refused += plan_dashboards
    results += dashboard_plan
    if refused or dry_run:
        return refused, results
    done = list(migration_rows)
    for position in unpublished:
        spec = specs[position]
        try:
            for slot, notebook in _notebook_slots(spec):
                answer = _publish(nova, directory, spec, notebook, dry_run=False)
                spec = _pinned(spec, slot, notebook, answer)
                done.append({"action": "published", "name": spec["name"], "notebook": f"{spec['ownerGroup']}/{PurePosixPath(notebook['file']).name}", "objectVersion": answer["objectVersion"], "kind": "Pipeline"})
            for index, python in _python_slots(spec):
                answer = _publish_python(nova, directory, spec, python, dry_run=False)
                spec = _pinned_python(spec, index, python, answer)
                done.append({"action": "published", "name": spec["name"], "python": f"{spec['ownerGroup']}/{PurePosixPath(python['file']).name}", "objectVersion": answer["objectVersion"], "kind": "Pipeline"})
            for index, dbt in _dbt_slots(spec):
                answer = _publish_dbt(nova, directory, spec, dbt, dry_run=False)
                spec = _pinned_dbt(spec, index, dbt, answer)
                name = dbt["project"].rstrip("/")
                done.append({"action": "published", "name": spec["name"], "dbt": f"{spec['ownerGroup']}/{name}.tar.gz", "objectVersion": answer["objectVersion"], "sha256": answer["sha256"], "kind": "Pipeline"})
        except apply.ApplyError as err:
            try:
                touched = _touched(nova, specs, done, [])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, str(err))], done
        specs[position] = spec
        try:
            verdict = apply.apply(nova, spec, dry_run=True)
        except apply.ApplyError as err:
            try:
                touched = _touched(nova, specs, done, [])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, str(err))], done
        if verdict.get("modified"):
            changed_by_hand.add(spec["name"])
        if verdict.get("adopt") and spec["name"] not in adopt:
            return [(target, f"{spec['name']} was made in Nova, not by a bundle; pass --adopt {spec['name']} to take it over")], done
    if changed_by_hand and not accept_drift and _drift_mode(directory, target) == "block":
        return _blocked(target, changed_by_hand), done
    owner = yaml.safe_load((Path(directory) / "bundle.yaml").read_text(encoding="utf-8"))["bundle"]["ownerGroup"]
    # The plan and the record name the whole rendered set: the pipelines and the stream apps,
    # in the order the deploy writes them. `render_streams` drops `kind` for `streams_put`, so
    # the plan copies carry it back (Nova reads a document without one as a Pipeline, #940).
    rendered = [*specs, *({**spec, "kind": "StreamApp"} for spec in stream_specs)]
    plan_id = None
    try:
        plan = nova.call("deployments_plan", body={
            "bundle": stamp["bundle"],
            "ownerGroup": owner,
            "target": target,
            "revision": stamp.get("revision"),
            "resources": rendered,
            "files": _digests(directory),
            "prune": prune,
        })
    except api.StardeltApiError as err:
        if getattr(err, "status", None) != 404:
            return [(target, f"the plan was refused: {err}")], done
        # A Nova before #784 has no plan route: deploy as before, and say so once.
        print("plan: this Nova does not answer a deployment plan; deploying without one", file=sys.stderr)
    else:
        if not plan.get("ok"):
            return [(target, f"{issue['path']}: {issue['message']}") for issue in plan.get("errors") or []], done
        plan_id = plan.get("planId")
    if migration_files:
        try:
            answer = nova.call(
                "migrations_apply",
                body={
                    "catalog": migration_catalog,
                    "target": target,
                    "files": migration_files,
                    "allowBreaking": allow_breaking,
                    "mode": mode,
                    "approvalId": migration_plan_id if mode == "production" else "",
                },
            )
        except api.StardeltApiError as err:
            return [(target, f"migrations: {err}")], results
        if not answer["ok"]:
            return [(target, f"migrations: {message}") for message in answer["errors"]], results
        applied = set(answer["applied"])
        for row in results:
            if row["action"] == "would-apply-migration" and row["name"] in applied:
                row["action"] = "migration-applied"
                row.pop("class", None)
    # A pipeline the plan found identical is not written again; the record still names it (#101).
    planned = {r["name"]: r for r in results if r.get("kind") == "Pipeline"}
    for spec in specs:
        row = planned.get(spec["name"], {})
        if row.get("action") == "would-update" and not row.get("changes") and not row.get("modified"):
            done.append({"action": "unchanged", "name": spec["name"], "kind": "Pipeline"})
            continue
        try:
            answer = apply.apply(nova, spec)
        except apply.ApplyError as err:
            try:
                touched = _touched(nova, specs, done, [])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, str(err))], done
        except api.StardeltApiError as err:
            try:
                touched = _touched(nova, specs, done, [])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, f"{spec['name']}: {err}")], done
        done.append({
            **answer,
            "kind": "Pipeline",
            **({"modified": True} if spec["name"] in changed_by_hand else {}),
            **({"diff": diffs[spec["name"]]} if diffs.get(spec["name"]) else {}),
        })
    for row in stream_rows:
        spec = stream_specs[row["position"]]
        try:
            nova.call("streams_put", path={"namespace": namespace, "name": spec["name"]}, body=spec)
        except api.StardeltApiError as err:
            try:
                touched = _touched(nova, specs, done, [])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, f"{spec['name']}: {err}")], done
        done.append({"action": "created" if row["action"] == "would-create" else "updated", "name": spec["name"], "kind": "StreamApp"})
    for namespace, name in stale:
        try:
            nova.call("pipelines_delete", path={"namespace": namespace, "name": name})
        except api.StardeltApiError as err:
            try:
                deleted = {r["name"] for r in done if r["action"] == "deleted"}
                touched = _touched(nova, specs, done, [s for s in stale if s[1] in deleted])
            except (api.StardeltApiError, KeyError) as listing_err:
                done.append({"action": "not-recorded", "reason": str(listing_err)})
            else:
                done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            return [(target, f"{name}: {err}")], done
        done.append({"action": "deleted", "name": name, "kind": "Pipeline"})
    for namespace, name in stale_streams:
        try:
            nova.call("streams_delete", path={"namespace": namespace, "name": name})
        except api.StardeltApiError as err:
            return [(target, f"{name}: {err}")], done
        done.append({"action": "deleted", "name": name, "kind": "StreamApp"})
    dashboard_problems, dashboard_rows = apply_dashboards(nova, directory, target, stamp, prune=prune, dry_run=False)
    if dashboard_problems:
        try:
            touched = _touched(nova, specs, done, stale)
        except (api.StardeltApiError, KeyError) as listing_err:
            done.append({"action": "not-recorded", "reason": str(listing_err)})
        else:
            done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
        return dashboard_problems, done
    done.extend(dashboard_rows)
    touched = _touched(nova, specs, done, stale)
    if smoke:
        smoke_problems, smoke_rows = run(
            nova, directory, target, only=smoke, timeout=smoke_timeout or None
        )
        done.extend(smoke_rows)
        reason = None
        if smoke_problems:
            reason = smoke_problems[0][1]
        elif not smoke_rows or smoke_rows[0]["state"] != "success":
            ended = smoke_rows[0] if smoke_rows else {"name": smoke, "state": "not started"}
            reason = f"{ended['name']} ended {ended['state']}"
            if ended.get("failedTasks"):
                reason += f" (failed tasks: {', '.join(ended['failedTasks'])})"
        if reason is not None:
            done.append(_record(nova, stamp, directory, target, "failed", touched, plan_id=None))
            if gate_fail != "rollback":
                return [(target, f"smoke gate: {reason}")], done
            try:
                rows = nova.call("deployments_list", query={"bundle": stamp["bundle"], "target": target}) or []
            except api.StardeltApiError as err:
                return [(target, f"smoke gate: {reason}; no rollback: the deployment record could not be read: {err}")], done
            previous = next((row for row in rows if row.get("status") == "applied"), None)
            if previous is None:
                return [(target, f"smoke gate: {reason}; no rollback: this bundle has no applied deployment to roll back to")], done
            try:
                rolled = nova.call("deployments_rollback", path={"id": previous["id"]})
            except api.StardeltApiError as err:
                return [(target, f"smoke gate: {reason}; the rollback to deployment {previous['id']} failed: {err}")], done
            done.append({"action": "rolled-back", "id": rolled["id"], "previousDeploymentId": previous["id"]})
            return [(target, f"smoke gate: {reason}; rolled back to deployment {previous['id']} as deployment {rolled['id']}")], done
    done.append(_record(nova, stamp, directory, target, "applied", touched, rendered, plan_id=plan_id))
    return [], done


def plan_markdown(target, results, files=()):
    """The plan as a Markdown table for a pull request comment (#99, #110).

    One row per result: the action, its kind (`Pipeline`, `StreamApp` or `Migration`, `—` when the row
    names none), the object's name, and its notes (what an update changes,
    the first next run, the published notebook, that it changed since deploy, or why the row was
    not recorded). `|` and line breaks inside a cell are escaped, so one name cannot break the table.
    ``files`` is the answer of :func:`plan_files`; when it is not empty a second table lists each file, its sha256 and its state.
    """
    def cell(value):
        return str(value).replace("|", "\\|").replace("\r", " ").replace("\n", " ")

    lines = [f"### Bundle plan · `{cell(target)}`", "", "| Action | Kind | Name | Notes |", "|---|---|---|---|"]
    for result in results:
        notes = []
        if result.get("changes"):
            notes.append(", ".join(str(change) for change in result["changes"]))
        if result.get("nextRuns"):
            notes.append(f"next: {result['nextRuns'][0]}")
        if result.get("notebook"):
            notes.append(f"notebook: {result['notebook']}")
        if result.get("modified"):
            notes.append("changed since deploy")
        if result.get("adopted"):
            notes.append("adopted")
        if result.get("reason"):
            notes.append(str(result["reason"]))
        lines.append(f"| {cell(result['action'])} | {cell(result.get('kind', '—'))} | {cell(result['name'])} | {cell('; '.join(notes) or '—')} |")
    if files:
        lines += ["", f"### Bundle files · `{cell(target)}`", ""]
        lines += ["| File | sha256 | State |", "|---|---|---|"]
        for file in files:
            lines.append(f"| {cell(file['path'])} | {file['sha256'][:12]} | {cell(file.get('state', '—'))} |")
    return "\n".join(lines) + "\n"


def approve(nova, plan_id):
    """Approve one migration plan that a production deploy needs a second person for: the API answer.

    ``plan_id`` is the ``planId`` Nova's 409 named. The caller must be someone other than the
    plan's author; Nova enforces that. Raises ``api.StardeltApiError`` with Nova's sentence.
    """
    return nova.call("migrations_approve", body={"planId": plan_id})


def summary(nova, directory, target):
    """What a deploy of ``target`` left on the stage, one row per object: ``(problems, rows)``.

    The rows are the objects ``destroy`` would list (stamped with this bundle's name and this target; in a
    ``development`` target only the caller's own). Each row has the ``name`` and, when Nova knows them, the
    ``revision`` (Git commit) it was deployed from, ``deployedBy``, ``deployedAt`` and ``modified`` (true when someone changed
    the object after the deploy). Every row carries its ``kind``: ``"Pipeline"``, ``"StreamApp"`` or
    ``"Dashboard"``; a dashboard row's ``revision`` is the commit its import stamp recorded. A bundle
    without a ``dashboards:`` block adds no dashboard rows and makes no request for them.
    Nothing is written.
    """
    problems, _, resolved = validate(directory, target)
    if problems:
        return problems, []
    mode = resolved[target][0]
    user = nova.me().get("user")
    if mode == "development" and not user:
        return [(target, "sign in first: a development target shows only your own pipelines")], []
    rows = []
    for pipeline in sorted(_deployed(nova, provenance(directory, target)["bundle"], target, mode, user), key=lambda p: p["name"]):
        stamp = pipeline["deployment"]
        row = {"name": pipeline["name"], "kind": "Pipeline"}
        for key in ("revision", "deployedBy", "deployedAt", "modified"):
            if stamp.get(key) is not None:
                row[key] = stamp[key]
        rows.append(row)
    _, _, stream_specs = render_streams(directory, target, user)
    if stream_specs:
        _, listed = _listed(nova)
        for stream in _deployed_streams(listed, provenance(directory, target)["bundle"], target, mode, user):
            stamp = stream.get("deployment") or {}
            row = {"name": stream["name"], "kind": "StreamApp"}
            for key in ("revision", "deployedBy", "deployedAt", "modified"):
                if stamp.get(key) is not None:
                    row[key] = stamp[key]
            rows.append(row)
    dashboard_problems, dashboard_rows = _imported_dashboards(nova, directory, target)
    rows += dashboard_rows
    rows.sort(key=lambda row: (row["name"], row.get("kind", "")))
    return dashboard_problems, rows


def _imported_dashboards(nova, directory, target):
    """The dashboards this bundle and group imported for ``target``, as ``summary`` rows.

    A bundle without a ``dashboards:`` block makes no request. The rows carry ``name``,
    ``kind`` and, when the import stamp has one, ``revision`` (the commit it recorded).
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as err:
        return [(str(root / "bundle.yaml"), f"cannot read it: {err}")], []
    if not isinstance(manifest, dict) or "dashboards" not in manifest:
        return [], []
    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    group = head.get("ownerGroup")
    if not (isinstance(group, str) and group):
        return [("bundle", "bundle.ownerGroup is required")], []
    try:
        listed = nova.call(
            "dashboards_list",
            query={"bundle": provenance(directory, target)["bundle"], "ownerGroup": group},
        ) or []
    except api.StardeltApiError as err:
        return [("dashboards", str(err))], []
    rows = []
    for row in listed:
        if row.get("target") != target:
            continue
        name = row.get("title") or str(row.get("id"))
        row_out = {"name": name, "kind": "Dashboard"}
        if row.get("commit"):
            row_out["revision"] = row["commit"]
        rows.append(row_out)
    return [], rows


def run(nova, directory, target, only=None, timeout=None, interval=5):
    """Start the pipelines an earlier deploy of ``target`` left on the stage, one after the other, and wait for each:
    ``(problems, results)``.

    The pipelines are the ones ``summary`` lists (stamped with this bundle's name and this target; in a ``development``
    target only the caller's own). ``only`` names one of them, with or without the ``dev-<user>-`` prefix. Each result is
    ``{"action": "ran", "name", "runId", "state"}`` (plus ``failedTasks`` when tasks failed). The first run that does not end
    ``success`` stops the rest. ``timeout`` (seconds, default no limit) gives up waiting for a run, which keeps going.
    """
    problems, _, resolved = validate(directory, target)
    if problems:
        return problems, []
    mode = resolved[target][0]
    user = nova.me().get("user")
    if mode == "development" and not user:
        return [(target, "sign in first: a development target runs only your own pipelines")], []
    prefix = f"dev-{_slug(user)}-" if mode == "development" else ""
    found = sorted(_deployed(nova, provenance(directory, target)["bundle"], target, mode, user), key=lambda p: p["name"])
    if only is not None:
        found = [p for p in found if p["name"] in (only, prefix + only)]
        if not found:
            return [(target, f"{only}: no pipeline of this bundle target is deployed under that name; `stardelt bundle summary` lists them")], []
    if not found:
        return [(target, "nothing is deployed from this bundle target: run `stardelt bundle deploy` first")], []
    results = []
    for pipeline in found:
        try:
            ended, tasks = runs.start(nova, pipeline["namespace"], pipeline["name"], wait=True, timeout=timeout, interval=interval)
        except runs.RunError as err:
            return [(target, f"{pipeline['name']}: {err}")], results
        row = {"action": "ran", "name": pipeline["name"], "runId": ended["runId"], "state": ended["state"]}
        failed = [task["taskId"] for task in tasks if task["state"] == "failed"]
        if failed:
            row["failedTasks"] = failed
        results.append(row)
        if ended["state"] != "success":
            break
    return [], results


def destroy(nova, directory, target, confirm=False, preview=None):
    """Remove everything an earlier deploy of ``target`` put on the stage: ``(problems, results)``.

    The candidates are exactly the pipelines ``--prune`` would remove if the bundle named none: the ones stamped with this
    bundle's name and this target (in a ``development`` target only the caller's own ``dev-<user>-`` ones). A pipeline made by
    hand, or stamped by another bundle or target, is never touched. With ``preview`` only the names prefixed with
    ``<preview>-`` are removed (a development target only). Without ``confirm`` nothing is removed and the results
    are ``would-delete`` lines; with it each pipeline is deleted and the results are ``deleted`` lines. The files of the
    bundle are not touched. Stream apps stamped by the same bundle and target are removed too, after the pipelines.
    """
    problems, _, resolved = validate(directory, target)
    if problems:
        return problems, []
    mode = resolved[target][0]
    user = nova.me().get("user")
    if mode == "development" and not user:
        return [(target, "sign in first: a development target removes only your own pipelines")], []
    if preview and mode != "development":
        return [(target, "a preview is only allowed on a development target")], []
    found = _stale(nova, provenance(directory, target)["bundle"], target, mode, user, set(), preview=preview)
    namespace, listed = _listed(nova)
    found_streams = [
        (namespace, stream["name"])
        for stream in _deployed_streams(listed, provenance(directory, target)["bundle"], target, mode, user, preview=preview)
    ]
    if not confirm:
        return [], [
            *({"action": "would-delete", "name": name, "kind": "Pipeline"} for _, name in found),
            *({"action": "would-delete", "name": name, "kind": "StreamApp"} for _, name in found_streams),
        ]
    done = []
    for namespace, name in found:
        nova.call("pipelines_delete", path={"namespace": namespace, "name": name})
        done.append({"action": "deleted", "name": name, "kind": "Pipeline"})
    for namespace, name in found_streams:
        nova.call("streams_delete", path={"namespace": namespace, "name": name})
        done.append({"action": "deleted", "name": name, "kind": "StreamApp"})
    return [], done


def _rollback_failed(nova, row, stamp, err, results):
    """The answer of a rollback that stopped at ``err``: the problem, and the attempt recorded as ``failed``."""
    touched = _touched(nova, row["resources"], results, [])
    return [("rollback", str(err))], [*results, _record_at(nova, row["ownerGroup"], stamp, row["target"], "failed", touched, row["resources"], previous_deployment_id=row["id"])]


def rollback(nova, deployment_id, dry_run=False):
    """Replay one recorded deployment: ``(problems, results)``.

    Reads ``deployments_get`` for the row, checks every stored document through ``pipelines_validate``
    (``would-create``/``would-update``, nothing written) and, unless ``dry_run``, creates or updates the
    pipelines exactly as the recorded deploy did, then records the replay as a new deployment of the same
    bundle, target, owner group and revision. A refusal stops at the first document and records the
    attempt as ``failed``. Pipelines the recorded deploy deleted are not recreated: they have no stored
    document.
    """
    try:
        row = nova.call("deployments_get", path={"id": deployment_id})
    except api.StardeltApiError as err:
        return [("rollback", f"deployment {deployment_id}: {err}")], []
    if row["status"] != "applied":
        return [("rollback", f"deployment {deployment_id} is {row['status']}: there is nothing to roll back to")], []
    documents = row.get("resources") or []
    if not documents:
        return [("rollback", f"deployment {deployment_id} recorded no rendered resources (recorded before migration 0027): deploy it again and roll that back")], []
    if dry_run:
        results = []
        for document in documents:
            try:
                results.append(apply.apply(nova, document, dry_run=True))
            except apply.ApplyError as err:
                return [("rollback", str(err))], results
        return [], results
    stamp = {"bundle": row["bundle"], "revision": row.get("revision"), "repository": row.get("repository")}
    for document in documents:
        try:
            apply.apply(nova, document, dry_run=True)
        except apply.ApplyError as err:
            return _rollback_failed(nova, row, stamp, err, [])
    results = []
    for document in documents:
        try:
            results.append(apply.apply(nova, document))
        except apply.ApplyError as err:
            return _rollback_failed(nova, row, stamp, err, results)
    results.append(_record_at(nova, row["ownerGroup"], stamp, row["target"], "applied", _touched(nova, documents, results, []), documents, previous_deployment_id=deployment_id))
    return [], results


MANIFEST = """bundle:
  name: {name}
  ownerGroup: {group}
variables:
  catalog:
    default: warehouse
    description: the catalog the pipelines read
include: [resources/*.yaml]
files: [sql/*.sql]
requires:
  connections: []
targets:
  dev:
    mode: development
    variables: {{catalog: warehouse}}
  prod:
    mode: production
    variables: {{catalog: warehouse}}
    runAs: pipeline-{group}
"""
PIPELINE = """name: daily
sqlFile: sql/daily.sql
params:
  catalog: "${var.catalog}"
schedule:
  cron: "0 3 * * *"
  timezone: UTC
"""
STATEMENT = (
    "-- A first statement that runs on any install: it reads no table.\n"
    "-- Replace it with your own. ${params.catalog} is filled in by the pipeline's params.\n"
    "select current_date as today, '${params.catalog}' as catalog\n"
)


def init(directory, name, group):
    """Write a small bundle that passes ``validate`` into ``directory``; returns the files written.

    Raises ``ValueError`` (one sentence) for a bad name or group, or when ``bundle.yaml`` already exists.
    """
    root = Path(directory)
    if not NAME.match(name):
        raise ValueError("the name must be 3 to 40 characters: lower-case letters, digits and dashes")
    if not GROUP.match(group):
        raise ValueError("the group must be a group name")
    if (root / "bundle.yaml").exists():
        raise ValueError(f"{root / 'bundle.yaml'} already exists")
    files = {
        "bundle.yaml": MANIFEST.format(name=name, group=group),
        "resources/daily.yaml": PIPELINE,
        "sql/daily.sql": STATEMENT,
    }
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return sorted(files)


class GenerateError(ValueError):
    """The one sentence that says why ``generate`` wrote nothing."""


def _picked_up(relative, patterns):
    return isinstance(patterns, list) and any(PurePosixPath(relative).match(p) for p in patterns if isinstance(p, str))


def _notebook_copy(nova, group, notebook, relative):
    """The bundle file for a pinned notebook: the stored bytes, one `notebook` slot, no network retry."""
    answer = nova.call(
        "notebooks_content",
        path={"group": group, "name": notebook["name"]},
        query={"version": notebook["objectVersion"]},
    )
    slot = {"file": relative}
    for key in ("params", "connection"):
        if notebook.get(key):
            slot[key] = notebook[key]
    return relative, json.dumps(answer, indent=1, sort_keys=True) + "\n", slot


def generate(nova, directory, namespace, name):
    """Write the pipeline ``namespace``/``name`` into the bundle in ``directory``; returns the relative paths written.

    The pipeline goes to ``resources/<name>.yaml``; a statement goes to ``sql/<name>.sql`` and is named there as
    ``sqlFile``. ``ownerGroup`` is left out because the bundle's group is the default. Raises ``GenerateError`` (one
    sentence) and writes nothing when ``bundle.yaml`` cannot be read, the pipeline is not one a file can change, belongs
    to another group than the bundle, a file would be overwritten, or the bundle's ``include`` or ``files`` would not
    pick a new file up.
    """
    root = Path(directory)
    try:
        manifest = yaml.safe_load((root / "bundle.yaml").read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError):
        raise GenerateError(f"{root / 'bundle.yaml'} is missing or cannot be read: write one with `stardelt bundle init`") from None
    if not isinstance(manifest, dict):
        raise GenerateError(f"{root / 'bundle.yaml'} must be a mapping")
    head = manifest.get("bundle") if isinstance(manifest.get("bundle"), dict) else {}
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,62}", name):
        raise GenerateError(f"{name!r} is not a plain pipeline name")
    answer = nova.call("pipelines_spec", path={"namespace": namespace, "name": name})
    if answer["managedBy"] != "nova" or not (answer["editable"] or answer["document"].get("tasks")):
        raise GenerateError(f"{name} cannot be changed from a file (it is managed outside Nova, or has a shape the form cannot edit)")
    document = dict(answer["document"])
    group = document.pop("ownerGroup", None)
    if group != head.get("ownerGroup"):
        raise GenerateError(f"{name} belongs to the group {group}, the bundle to {head.get('ownerGroup')}: a bundle publishes the pipelines of one group")
    document.pop("name", None)
    statement = document.pop("sql", None)
    pipeline = {"name": name}
    files = {}
    tasks = document.pop("tasks", None) or []
    for task in tasks:
        notebook = task.get("notebook")
        if isinstance(notebook, dict):
            if not notebook.get("name") or not notebook.get("objectVersion"):
                raise GenerateError(f"{name} task {task['name']}: a notebook needs a name and an objectVersion")
            relative = f"notebooks/{name}-{task['name']}.ipynb"
            relative, text, slot = _notebook_copy(nova, group, notebook, relative)
            task["notebook"] = slot
            files[relative] = text
            continue
        text = task.pop("sql", None)
        if text is None:
            continue
        relative = f"sql/{name}-{task['name']}.sql"
        task["sqlFile"] = relative
        files[relative] = text if text.endswith("\n") else text + "\n"
    if tasks:
        pipeline["tasks"] = tasks
    if statement is not None:
        pipeline["sqlFile"] = f"sql/{name}.sql"
        files[pipeline["sqlFile"]] = statement if statement.endswith("\n") else statement + "\n"
    notebook = document.pop("notebook", None)
    if isinstance(notebook, dict):
        if not notebook.get("name") or not notebook.get("objectVersion"):
            raise GenerateError(f"{name}: a notebook needs a name and an objectVersion")
        relative = f"notebooks/{notebook['name']}"
        relative, text, slot = _notebook_copy(nova, group, notebook, relative)
        pipeline["notebook"] = slot
        files[relative] = text
    pipeline.update(document)
    files[f"resources/{name}.yaml"] = yaml.dump(
        pipeline, Dumper=apply._BlockDumper, sort_keys=False, allow_unicode=True, default_flow_style=False
    )
    for relative in sorted(files):
        key = "files" if relative.startswith(("sql/", "notebooks/")) else "include"
        if not _picked_up(relative, manifest.get(key)):
            raise GenerateError(f"{relative} would not be picked up: add a pattern for it under {key} in bundle.yaml")
        if (root / relative).exists():
            raise GenerateError(f"{root / relative} already exists: generate does not overwrite it")
    for relative, text in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return sorted(files)
