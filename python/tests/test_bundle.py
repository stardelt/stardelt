"""Bundles (stardelt.bundle) and ``stardelt bundle validate``: offline, no network, no sign-in."""

import io
import json
import os
import shutil
import subprocess

import pytest
import yaml

from stardelt import bundle, cli

MANIFEST = """
bundle: {name: sales-etl, ownerGroup: sales}
variables:
  catalog: {default: sales_dev}
  unused: {default: x}
include: [resources/*.yaml]
files: [sql/*.sql, notebooks/*.ipynb]
requires: {connections: [crm-db]}
targets:
  dev:  {mode: development, variables: {catalog: sales_dev}}
  prod: {mode: production, variables: {catalog: sales}, runAs: pipeline-sales}
"""
LOAD = "name: load\nownerGroup: sales\nsqlFile: sql/load.sql\nschedule: {cron: '0 3 * * *', timezone: Europe/Berlin}\n"
NIGHTLY = "name: nightly\nsql: select * from ${var.catalog}.demo.trips\n"
STREAM = (
    "kind: StreamApp\nname: measurements\nownerGroup: sales\n"
    "source: {topic: pegelonline.measurements}\n"
    'sink: {catalog: "${var.catalog}", table: bronze.measurements, mode: merge, mergeKeys: [station]}\n'
)


def make(tmp_path, manifest=MANIFEST, resources=None, files=None):
    (tmp_path / "bundle.yaml").write_text(manifest)
    (tmp_path / "resources").mkdir(exist_ok=True)
    for name, text in (resources if resources is not None else {"load.yaml": LOAD, "nightly.yaml": NIGHTLY}).items():
        (tmp_path / "resources" / name).write_text(text)
    for name, text in (files if files is not None else {"sql/load.sql": "select 1", "notebooks/explore.ipynb": "{}"}).items():
        path = tmp_path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path


def said(problems):
    return " | ".join(f"{where}: {message}" for where, message in problems)


def test_a_good_bundle_resolves_the_pipelines_of_every_target(tmp_path):
    problems, warnings, resolved = bundle.validate(make(tmp_path))
    assert problems == []
    assert resolved == {"dev": ("development", ["load", "nightly"]), "prod": ("production", ["load", "nightly"])}
    assert warnings == ["variable 'unused' is declared but no pipeline file uses it"]


def test_the_command_prints_one_line_per_target_without_a_host_or_a_sign_in(tmp_path):
    make(tmp_path)
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["bundle", "validate", str(tmp_path), "-t", "prod"], environ={}, stdout=out, stderr=err)
    assert (code, out.getvalue()) == (0, "prod (production): load, nightly\n")
    assert "warning" in err.getvalue()


def test_the_command_exits_2_with_one_sentence_per_problem(tmp_path):
    make(tmp_path, manifest=MANIFEST.replace("sales-etl", "X"))
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["bundle", "validate", str(tmp_path)], environ={}, stdout=out, stderr=err)
    assert (code, out.getvalue()) == (2, "")
    assert "stardelt: bundle.name: must be 3 to 40 characters" in err.getvalue()


def test_unknown_keys_and_a_missing_manifest_are_problems(tmp_path):
    assert "no bundle.yaml here" in said(bundle.validate(tmp_path)[0])
    make(tmp_path, manifest=MANIFEST + "colour: red\n")
    assert "unknown key 'colour'" in said(bundle.validate(tmp_path)[0])


def test_a_variable_must_be_declared_and_have_a_value_in_every_target(tmp_path):
    manifest = MANIFEST.replace("  catalog: {default: sales_dev}\n", "  catalog: {}\n").replace("dev:  {mode: development, variables: {catalog: sales_dev}}", "dev:  {mode: development}")
    problems = said(bundle.validate(make(tmp_path, manifest=manifest))[0])
    assert "nightly.yaml (dev): ${var.catalog} has no value" in problems
    manifest = MANIFEST.replace("variables: {catalog: sales}, runAs", "variables: {catalog: sales, other: 1}, runAs")
    assert "variable 'other' is not declared" in said(bundle.validate(make(tmp_path, manifest=manifest))[0])


def test_a_production_target_needs_a_run_as_principal_of_the_owner_group(tmp_path):
    for run_as in ("", ", runAs: pipeline-other", ", runAs: someone", ", runAs: pipeline-sales-prod"):
        manifest = MANIFEST.replace(", runAs: pipeline-sales", run_as)
        assert "a production target needs runAs: pipeline-sales" in said(bundle.validate(make(tmp_path, manifest=manifest))[0]), run_as


def test_the_gate_setting_is_checked_offline_and_defaults_to_none(tmp_path):
    back = MANIFEST.replace("runAs: pipeline-sales}", "runAs: pipeline-sales, onGateFail: back}")
    assert said(bundle.validate(make(tmp_path, manifest=back))[0]) == "targets.prod: onGateFail must be one of none, rollback"
    rollback = MANIFEST.replace("runAs: pipeline-sales}", "runAs: pipeline-sales, onGateFail: rollback}")
    assert bundle.validate(make(tmp_path, manifest=rollback))[0] == []


def test_every_pipeline_file_must_be_a_pipeline_with_one_source_inside_the_bundle(tmp_path):
    resources = {"a.yaml": "sql: select 1\n", "b.yaml": "name: b\nsql: select 1\nsqlFile: sql/load.sql\n", "c.yaml": "name: c\nsqlFile: sql/missing.sql\n",
                 "d.yaml": "name: d\nnotebook: {file: notebooks/none.ipynb}\n", "e.yaml": "name: e\nownerGroup: other\nsql: select 1\n"}
    problems = said(bundle.validate(make(tmp_path, resources=resources), "dev")[0])
    assert "a.yaml (dev): the file must be one JSON or YAML object with a \"name\"" in problems
    assert "b.yaml (dev): give exactly one of sql, sqlFile or notebook" in problems
    assert "c.yaml (dev): sqlFile 'sql/missing.sql' is not among the bundle's files" in problems
    assert "d.yaml (dev): notebook file 'notebooks/none.ipynb' is not among the bundle's files" in problems
    assert "e.yaml (dev): ownerGroup 'other' is not the bundle's group 'sales'" in problems


def test_two_files_with_one_pipeline_name_and_a_pattern_that_matches_nothing_are_problems(tmp_path):
    problems = said(bundle.validate(make(tmp_path, resources={"a.yaml": NIGHTLY, "b.yaml": NIGHTLY}), "dev")[0])
    assert "two pipeline files define 'nightly'" in problems
    problems = said(bundle.validate(make(tmp_path, manifest=MANIFEST.replace("notebooks/*.ipynb", "notebooks/*.nope")))[0])
    assert "notebooks/*.nope: matches no file" in problems


def test_a_stream_file_validates_and_is_not_a_pipeline_name(tmp_path):
    problems, warnings, resolved = bundle.validate(make(tmp_path, resources={"load.yaml": LOAD, "nightly.yaml": NIGHTLY, "streams.yaml": STREAM}))
    assert problems == []
    assert resolved["prod"] == ("production", ["load", "nightly"]), "a stream app is not a pipeline name"
    assert warnings == ["variable 'unused' is declared but no pipeline file uses it"]


def test_a_stream_file_that_is_a_pipeline_or_names_another_group_is_refused(tmp_path):
    for extra, sentence in (
        ("sql: select 1\n", "a StreamApp is not a pipeline: remove sql"),
        ("publish: wap\n", "a StreamApp is not a pipeline: remove publish"),
        ("sink: {catalog: c, table: no-dot}\n", "sink.table is schema.table"),
    ):
        stream = f"kind: StreamApp\nname: measurements\nsource: {{topic: t}}\nsink: {{catalog: c, table: bronze.m}}\n{extra}"
        problems = said(bundle.validate(make(tmp_path, resources={"streams.yaml": stream}), "dev")[0])
        assert sentence in problems, extra


def test_an_unknown_kind_is_refused(tmp_path):
    problems = said(bundle.validate(make(tmp_path, resources={"a.yaml": "kind: Topic\nname: t\n"}), "dev")[0])
    assert "a.yaml (dev): kind must be one of Pipeline, StreamApp" in problems


def test_render_streams_gives_the_bodies_streams_put_takes(tmp_path):
    problems, mode, specs = bundle.render_streams(
        make(tmp_path, resources={"load.yaml": LOAD, "nightly.yaml": NIGHTLY, "streams.yaml": STREAM}), "dev", "alice"
    )
    assert (problems, mode) == ([], "development")
    assert specs == [
        {
            "name": "dev-alice-measurements",
            "ownerGroup": "sales",
            "source": {"topic": "pegelonline.measurements"},
            "sink": {"catalog": "sales_dev", "table": "bronze.measurements", "mode": "merge", "mergeKeys": ["station"]},
        }
    ]


def test_paths_must_stay_inside_the_bundle_and_links_and_big_files_are_refused(tmp_path):
    problems = said(bundle.validate(make(tmp_path, manifest=MANIFEST.replace("sql/*.sql", "../*.sql")))[0])
    assert "a pattern must stay inside the bundle" in problems
    make(tmp_path)
    outside = tmp_path.parent / "outside.sql"
    outside.write_text("select 2")
    os.symlink(outside, tmp_path / "sql" / "link.sql")
    assert "sql/link.sql: a symbolic link is not allowed" in said(bundle.validate(tmp_path)[0])
    os.unlink(tmp_path / "sql" / "link.sql")
    (tmp_path / "sql" / "big.sql").write_bytes(b"x" * (bundle.MAX_BYTES + 1))
    assert "sql/big.sql: larger than 5 MiB" in said(bundle.validate(tmp_path)[0])


def test_a_target_filter_and_an_unknown_target(tmp_path):
    make(tmp_path)
    problems, _, resolved = bundle.validate(tmp_path, "dev")
    assert problems == [] and list(resolved) == ["dev"]
    assert "no target named 'nope' (targets: dev, prod)" in said(bundle.validate(tmp_path, "nope")[0])


def test_init_writes_a_bundle_that_validates(tmp_path):
    written = bundle.init(tmp_path / "shop", "shop-etl", "shop")
    assert written == ["bundle.yaml", "resources/daily.yaml", "sql/daily.sql"]
    problems, warnings, resolved = bundle.validate(tmp_path / "shop")
    assert (problems, warnings) == ([], [])
    assert resolved == {"dev": ("development", ["daily"]), "prod": ("production", ["daily"])}
    assert "runAs: pipeline-shop" in (tmp_path / "shop" / "bundle.yaml").read_text()
    assert "timezone: UTC" in (tmp_path / "shop" / "resources" / "daily.yaml").read_text(), "Nova needs both fields"
    statement = (tmp_path / "shop" / "sql" / "daily.sql").read_text()
    assert " from " not in statement.lower(), "the starter's first run must not depend on a table"
    assert "${params.catalog}" in statement


def test_an_unknown_target_key_is_refused(tmp_path):
    manifest = MANIFEST.replace(
        "prod: {mode: production, variables: {catalog: sales}, runAs: pipeline-sales}",
        'prod: {mode: production, variables: {catalog: sales}, runAs: pipeline-sales, schedual: "0 3 * * *"}',
    )
    problems, _, _ = bundle.validate(make(tmp_path, manifest=manifest))
    assert [where for where, _ in problems] == ["targets.prod"]
    assert problems[0][1].startswith("unknown key 'schedual'")


def test_a_schedule_needs_both_cron_and_timezone_because_nova_refuses_it_otherwise(tmp_path):
    sentence = "schedule needs both cron and timezone (an IANA zone such as Europe/Berlin)"
    for schedule in ("{cron: '0 3 * * *'}", "{timezone: UTC}", "{cron: '', timezone: UTC}", "'0 3 * * *'", "{cron: 3, timezone: UTC}"):
        resources = {"load.yaml": f"name: load\nownerGroup: sales\nsqlFile: sql/load.sql\nschedule: {schedule}\n"}
        problems, _, _ = bundle.validate(make(tmp_path, resources=resources))
        assert sentence in said(problems), schedule
        assert "load.yaml (dev)" in said(problems) and "load.yaml (prod)" in said(problems), schedule
    resources = {"load.yaml": "name: load\nownerGroup: sales\nsqlFile: sql/load.sql\n"}
    assert bundle.validate(make(tmp_path, resources=resources))[0] == [], "a pipeline without a schedule runs on demand"


def test_a_bundle_pipeline_carries_triggers_and_a_dev_copy_drops_them(tmp_path):
    resources = {
        "load.yaml": (
            "name: load\nownerGroup: sales\nsql: select 1\ntriggers:\n"
            "  - {tablesUpdated: [bronze.shop.orders]}\n"
        )
    }
    problems, _, _ = bundle.validate(make(tmp_path, resources=resources))
    assert problems == [], said(problems)
    _, _, specs = bundle.render(make(tmp_path, resources=resources), "prod")
    assert specs[0]["triggers"] == [{"tablesUpdated": ["bronze.shop.orders"]}]
    _, _, dev = bundle.render(make(tmp_path, resources=resources), "dev", user="ada")
    assert "triggers" not in dev[0], "a development copy must not fire on a production table"
    _, _, preview = bundle.render(make(tmp_path, resources=resources), "prod", preview="pr-1")
    assert "triggers" not in preview[0], "a preview must not fire"


def test_a_trigger_needs_one_entry_tables_and_all_or_any(tmp_path):
    cases = (
        ("triggers: []", "triggers holds one entry today"),
        ("triggers: [{tablesUpdated: [bronze]}]", "not catalog.schema.table"),
        ("triggers: [{tablesUpdated: [bronze.shop.orders], mode: every}]", "mode must be all or any"),
        ("triggers: [{tablesUpdated: [bronze.shop.orders]}]\nschedule: {cron: '0 3 * * *', timezone: UTC}", "not both"),
    )
    for body, message in cases:
        resources = {"load.yaml": f"name: load\nownerGroup: sales\nsql: select 1\n{body}\n"}
        problems, _, _ = bundle.validate(make(tmp_path, resources=resources))
        assert message in said(problems), (body, said(problems))


def test_init_refuses_a_bad_name_a_bad_group_and_an_existing_bundle_and_writes_nothing(tmp_path):
    for name, group, said in (("X", "shop", "the name must be"), ("shop-etl", "", "the group must be")):
        try:
            bundle.init(tmp_path, name, group)
        except ValueError as err:
            assert said in str(err)
        else:
            raise AssertionError("expected a ValueError")
    assert list(tmp_path.iterdir()) == []
    bundle.init(tmp_path, "shop-etl", "shop")
    try:
        bundle.init(tmp_path, "shop-etl", "shop")
    except ValueError as err:
        assert "already exists" in str(err)
    else:
        raise AssertionError("expected a ValueError")


def test_the_init_command_says_what_it_wrote_and_exits_2_on_a_mistake(tmp_path):
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["bundle", "init", str(tmp_path / "b"), "--name", "shop-etl", "--group", "shop"], environ={}, stdout=out, stderr=err)
    assert (code, out.getvalue()) == (0, "") and "wrote bundle.yaml, resources/daily.yaml, sql/daily.sql" in err.getvalue()
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["bundle", "init", str(tmp_path / "b"), "--name", "shop-etl", "--group", "shop"], environ={}, stdout=out, stderr=err)
    assert code == 2 and "already exists" in err.getvalue()


TASK_FILES = {
    "sql/schema.sql": "create table gold.schema (id bigint);\n",
    "sql/customers.sql": "select 1\n",
    "notebooks/explore.ipynb": "{}",
}


def task_bundle(directory, tasks, extra=""):
    """A bundle whose one resource file gives ``tasks`` (one YAML block entry per string)."""
    resource = "name: shop-gold\n" + extra + "tasks:\n" + "".join(f"  - {task}\n" for task in tasks)
    return make(directory, resources={"gold.yaml": resource}, files=dict(TASK_FILES))


def test_a_pipeline_may_carry_several_tasks(tmp_path):
    task_bundle(tmp_path, ["{name: schema, sqlFile: sql/schema.sql}", "{name: customers, sqlFile: sql/customers.sql, dependsOn: [schema]}"])
    assert bundle.validate(tmp_path)[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs == [
        {
            "name": "shop-gold",
            "tasks": [
                {"name": "schema", "sql": "create table gold.schema (id bigint);\n"},
                {"name": "customers", "sql": "select 1\n", "dependsOn": ["schema"]},
            ],
            "ownerGroup": "sales",
        }
    ]


PYTHON_MANIFEST = MANIFEST.replace("notebooks/*.ipynb", "notebooks/*.ipynb, python/*")


def python_bundle(directory, tasks, files=None):
    """A bundle whose one resource file gives ``tasks``, and whose ``files:`` pattern also carries ``python/``."""
    resource = "name: shop-gold\ntasks:\n" + "".join(f"  - {task}\n" for task in tasks)
    return make(
        directory,
        manifest=PYTHON_MANIFEST,
        resources={"gold.yaml": resource},
        files={**TASK_FILES, **(files if files is not None else {"python/job.py": "print('hi')\n"})},
    )


def test_a_python_task_is_validated_against_the_bundles_files(tmp_path):
    """`python` (#14 slice 3): the source names a `.py` file that is in the bundle."""
    python_bundle(tmp_path, ["{name: run, python: {file: python/job.py}}"])
    assert bundle.validate(tmp_path)[0] == []
    outside = tmp_path / "outside"
    outside.mkdir()
    python_bundle(outside, ["{name: run, python: {file: python/none.py}}"])
    assert "python file 'python/none.py' is not among the bundle's files" in said(bundle.validate(outside)[0])


def test_a_python_task_names_a_py_file_and_no_version(tmp_path):
    python_bundle(tmp_path, ["{name: run, python: {file: python/job.txt}}"], {"python/job.txt": "print('hi')\n"})
    assert "must end in .py, start with a letter or digit" in said(bundle.validate(tmp_path)[0])
    versioned = tmp_path / "versioned"
    versioned.mkdir()
    python_bundle(versioned, ["{name: run, python: {file: python/job.py, objectVersion: v1}}"])
    assert "a python task that names a file cannot also name a version" in said(bundle.validate(versioned)[0])


def test_a_dbt_task_validates_and_renders(tmp_path):
    """`dbt` (#112 slice 1b): a task source that names a project already in the tool image."""
    task_bundle(tmp_path, ["{name: build, dbt: {project: shop, select: 'tag:marts', threads: 4}}"])
    assert bundle.validate(tmp_path, "prod")[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"][0]["dbt"] == {"project": "shop", "select": "tag:marts", "threads": 4}
    assert specs[0]["tasks"] == [{"name": "build", "dbt": {"project": "shop", "select": "tag:marts", "threads": 4}}]
    assert specs[0]["ownerGroup"] == "sales"


def test_a_quality_task_validates_and_renders(tmp_path):
    """`quality` (#114 S1): the SQL assertions the loader runs, written in the bundle."""
    task_bundle(
        tmp_path,
        ["{name: gate, quality: {checks: [{name: no_null_ids, sql: 'SELECT 1 WHERE 1=0', severity: warn}]}}"],
    )
    assert bundle.validate(tmp_path, "prod")[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"] == [
        {"name": "gate", "quality": {"checks": [{"name": "no_null_ids", "sql": "SELECT 1 WHERE 1=0", "severity": "warn"}]}}
    ]
    assert specs[0]["ownerGroup"] == "sales"


NOTES = "notebooks/explore.ipynb"  # the notebook fixture TASK_FILES already writes


@pytest.mark.parametrize("publish", ["wap", "proposal"])
def test_a_wap_check_may_name_the_audit_branch(tmp_path, publish):
    """`${table}` is the branch the run audits (#114); the loader resolves it since #858."""
    task_bundle(
        tmp_path,
        [
            "{name: build, notebook: {file: " + NOTES + "}, writes: [gold.shop.daily]}",
            "{name: gate, quality: {checks: [{name: no_null_ids, sql: 'SELECT 1 FROM ${table}'}]}}",
        ],
        extra=f"publish: {publish}\n",
    )
    assert bundle.validate(tmp_path, "prod")[0] == []


def test_a_table_placeholder_needs_wap_and_one_written_table(tmp_path):
    direct = tmp_path / "direct"
    direct.mkdir()
    task_bundle(direct, ["{name: gate, quality: {checks: [{name: c, sql: 'SELECT 1 FROM ${table}'}]}}"])
    assert "a check that names ${table} needs publish: wap in the pipeline" in said(bundle.validate(direct)[0])

    two = tmp_path / "two"
    two.mkdir()
    task_bundle(
        two,
        [
            "{name: build, notebook: {file: " + NOTES + "}, writes: [gold.shop.a, gold.shop.b]}",
            "{name: gate, quality: {checks: [{name: c, sql: 'SELECT 1 FROM ${table}'}]}}",
        ],
        extra="publish: wap\n",
    )
    assert "${table} names the audit branch of one table, and this pipeline writes 2" in said(bundle.validate(two)[0])


def test_quality_task_rules_are_reported(tmp_path):
    needs_checks = "a quality task needs checks (a list of 1 to 50 SQL assertions)"
    needs_name = "a check needs a name (1 to 63 letters, digits, dashes or underscores, starting with a letter or a digit)"
    many = "[" + ", ".join(f"{{name: c{index}, sql: 'select 1'}}" for index in range(51)) + "]"
    rows = [
        ("{name: x, quality: {checks: []}}", needs_checks),
        (f"{{name: x, quality: {{checks: {many}}}}}", needs_checks),
        ("{name: x, quality: yes}", "quality must be a mapping with checks"),
        ("{name: x, quality: {checks: [{name: '-bad', sql: 'select 1'}]}}", needs_name),
        (
            "{name: x, quality: {checks: [{name: c, sql: 'select 1'}, {name: c, sql: 'select 2'}]}}",
            "the check name is used twice",
        ),
        ("{name: x, quality: {checks: [{name: c, sql: ''}]}}", "a check's sql must be a non-empty string of at most 20000 characters"),
        (
            "{name: x, quality: {checks: [{name: c, sql: '" + "x" * 21000 + "'}]}}",
            "a check's sql must be a non-empty string of at most 20000 characters",
        ),
        ("{name: x, quality: {checks: [{name: c, sql: 'select 1', severity: fatal}]}}", "a check's severity must be error or warn"),
        (
            "{name: x, quality: {checks: [{name: c, sql: 'select 1', model: x}]}}",
            "a check accepts only name, sql and severity (found `model`)",
        ),
    ]
    for index, (task, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, [task])
        problems = bundle.validate(directory)[0]
        assert problems[0][0] == "resources/gold.yaml (dev), task 'x'", problems
        assert expected in said(problems), problems


def test_a_quality_task_cannot_also_give_sql(tmp_path):
    task_bundle(tmp_path, ["{name: gate, sql: select 1, quality: {checks: [{name: c, sql: 'select 2'}]}}"])
    assert "task 'gate': give exactly one of sql, sqlFile, notebook, dbt, quality, python, spark-pipeline, delta-snapshot, delta-copy or ingest-files" in said(bundle.validate(tmp_path)[0])


def test_a_delta_snapshot_task_validates_and_renders(tmp_path):
    """A `delta-snapshot` task carries its three config values into the deploy body."""
    task_bundle(
        tmp_path,
        [
            "{name: snap, delta-snapshot: {source: 's3://lake/delta/events', target: warehouse.gold.events, targetLocation: 's3://lake/iceberg/events'}}"
        ],
    )
    assert bundle.validate(tmp_path)[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"] == [
        {
            "name": "snap",
            "deltaSnapshot": {
                "source": "s3://lake/delta/events",
                "target": "warehouse.gold.events",
                "targetLocation": "s3://lake/iceberg/events",
            },
        }
    ]


def test_delta_snapshot_task_rules_are_reported(tmp_path):
    rows = [
        (
            ["{name: snap, delta-snapshot: s3://lake/x}"],
            "delta-snapshot must be a mapping with source, target and targetLocation",
        ),
        (
            ["{name: snap, delta-snapshot: {source: 's3://lake/delta/events', target: warehouse.gold.events}}"],
            "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)",
        ),
        (
            ["{name: snap, delta-snapshot: {source: 's3://lake/delta/events', target: warehouse.gold.events, targetLocation: 's3://lake/iceberg/events', extra: x}}"],
            "a delta-snapshot task accepts only config.source, config.target and config.targetLocation",
        ),
        (
            ["{name: snap, delta-snapshot: {source: 'http://169.254.169.254/x', target: warehouse.gold.events, targetLocation: 's3://lake/iceberg/events'}}"],
            "delta-snapshot config.source and config.targetLocation must be s3://<bucket>/<prefix> locations",
        ),
        (
            ["{name: snap, delta-snapshot: {source: 's3://lake/delta/events', target: gold.events, targetLocation: 's3://lake/iceberg/events'}}"],
            "delta-snapshot config.target must be <catalog>.<namespace>.<table>",
        ),
        (
            ["{name: snap, delta-snapshot: {source: 's3://lake/delta/events', target: warehouse.gold.events, targetLocation: 's3://lake/delta/events'}}"],
            "delta-snapshot config.targetLocation must be a separate empty location, not the source, inside it or above it",
        ),
    ]
    for index, (tasks, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, tasks)
        problems = bundle.validate(directory)[0]
        assert problems[0][0] == "resources/gold.yaml (dev), task 'snap'", problems
        assert expected in said(problems), problems


def test_a_delta_copy_task_validates_and_renders(tmp_path):
    """A `delta-copy` task carries its three config values into the deploy body."""
    task_bundle(
        tmp_path,
        [
            "{name: copy, delta-copy: {source: 's3://lake/delta/events', target: warehouse.gold.events_copy, targetLocation: 's3://lake/iceberg/events_copy'}}"
        ],
    )
    assert bundle.validate(tmp_path)[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"] == [
        {
            "name": "copy",
            "deltaCopy": {
                "source": "s3://lake/delta/events",
                "target": "warehouse.gold.events_copy",
                "targetLocation": "s3://lake/iceberg/events_copy",
            },
        }
    ]


def test_delta_copy_task_rules_are_reported(tmp_path):
    rows = [
        (
            ["{name: copy, delta-copy: s3://lake/x}"],
            "delta-copy must be a mapping with source, target and targetLocation",
        ),
        (
            ["{name: copy, delta-copy: {source: 's3://lake/delta/events', target: warehouse.gold.events_copy}}"],
            "a delta-copy task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)",
        ),
        (
            ["{name: copy, delta-copy: {source: 's3://lake/delta/events', target: warehouse.gold.events_copy, targetLocation: 's3://lake/iceberg/events_copy', extra: x}}"],
            "a delta-copy task accepts only config.source, config.target and config.targetLocation",
        ),
        (
            ["{name: copy, delta-copy: {source: 'http://169.254.169.254/x', target: warehouse.gold.events_copy, targetLocation: 's3://lake/iceberg/events_copy'}}"],
            "delta-copy config.source and config.targetLocation must be s3://<bucket>/<prefix> locations",
        ),
        (
            ["{name: copy, delta-copy: {source: 's3://lake/delta/events', target: gold.events_copy, targetLocation: 's3://lake/iceberg/events_copy'}}"],
            "delta-copy config.target must be <catalog>.<namespace>.<table>",
        ),
        (
            ["{name: copy, delta-copy: {source: 's3://lake/delta/events', target: warehouse.gold.events_copy, targetLocation: 's3://lake/delta/events'}}"],
            "delta-copy config.targetLocation must be a separate empty location, not the source, inside it or above it",
        ),
    ]
    for index, (tasks, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, tasks)
        problems = bundle.validate(directory)[0]
        assert problems[0][0] == "resources/gold.yaml (dev), task 'copy'", problems
        assert expected in said(problems), problems


def test_an_ingest_files_task_validates_and_renders(tmp_path):
    """`ingest-files` (#4226): a volume or connection source with format, target and merge options."""
    task_bundle(
        tmp_path,
        [
            "{name: ingest, ingest-files: {volume: landing, prefix: 'events/', glob: '*.json', format: json, "
            "target: warehouse.bronze.events, mode: merge, mergeKeys: [id, day], schemaEvolution: rescue, "
            "quarantineTable: warehouse.meta.bad_events, checkpointTable: warehouse.meta.ingest_checkpoints, "
            "formatOptions: {delimiter: ',', header: 'true'}}}"
        ],
    )
    assert bundle.validate(tmp_path)[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"] == [
        {
            "name": "ingest",
            "ingestFiles": {
                "volume": "landing",
                "prefix": "events/",
                "glob": "*.json",
                "format": "json",
                "target": "warehouse.bronze.events",
                "mode": "merge",
                "mergeKeys": ["id", "day"],
                "schemaEvolution": "rescue",
                "quarantineTable": "warehouse.meta.bad_events",
                "checkpointTable": "warehouse.meta.ingest_checkpoints",
                "formatOptions": {"delimiter": ",", "header": "true"},
            },
        }
    ]


def test_an_ingest_files_task_accepts_a_connection_source_and_defaults(tmp_path):
    task_bundle(
        tmp_path,
        [
            "{name: ingest, connection: lake-s3, ingest-files: {format: csv, target: warehouse.bronze.events}}"
        ],
    )
    assert bundle.validate(tmp_path)[0] == []
    problems, _, specs = bundle.render(tmp_path, "prod", "alice")
    assert problems == []
    assert specs[0]["tasks"] == [
        {
            "name": "ingest",
            "connection": "lake-s3",
            "ingestFiles": {"format": "csv", "target": "warehouse.bronze.events"},
        }
    ]


def test_ingest_files_task_rules_are_reported(tmp_path):
    valid = "{format: json, target: warehouse.bronze.events, volume: landing}"
    many_options = ", ".join(f"k{index}: v" for index in range(17))
    many_keys = ", ".join(f"k{index}" for index in range(17))
    rows = [
        (
            ["{name: ingest, ingest-files: landing}"],
            "ingest-files must be a mapping with format, target, mode and schemaEvolution",
        ),
        (
            ["{name: ingest, config: {file: x}, ingest-files: " + valid + "}"],
            "an ingest-files task cannot set config: its parameters belong in ingestFiles",
        ),
        (
            ["{name: ingest, connection: lake-s3, ingest-files: " + valid + "}"],
            "an ingest-files task needs exactly one of ingestFiles.volume and connection",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events}}"],
            "an ingest-files task needs exactly one of ingestFiles.volume and connection",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: Landing}}"],
            "ingestFiles.volume must be a volume name (1 to 40 lower-case letters, digits and dashes, starting with a letter)",
        ),
        (
            ["{name: ingest, ingest-files: {format: xml, target: warehouse.bronze.events, volume: landing}}"],
            "ingest-files format must be csv, json or parquet",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, mode: upsert}}"],
            "ingest-files mode must be append or merge",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, schemaEvolution: strict}}"],
            "ingest-files schemaEvolution must be addColumns, rescue or fail",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, mode: merge}}"],
            "an ingest-files task in merge mode needs at least one mergeKeys entry",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, mergeKeys: [id]}}"],
            "an ingest-files task names mergeKeys only in merge mode",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, mode: merge, mergeKeys: [id, id]}}"],
            "ingest-files mergeKeys must name each column once",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, mode: merge, mergeKeys: [" + many_keys + "]}}"],
            "ingest-files mergeKeys names at most 16 columns",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, prefix: '../events'}}"],
            "ingest-files prefix must be a relative path without .., // or a leading /",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, glob: '/events/*.json'}}"],
            "ingest-files glob must be a relative path without .., // or a leading /",
        ),
        (
            ['{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, prefix: "a\\\\b"}}'],
            "ingest-files prefix must not contain backslash or control characters",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: bronze.events, volume: landing}}"],
            "ingestFiles.target must be catalog.schema.table",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, quarantineTable: warehouse.bad}}"],
            "ingestFiles.quarantineTable must be catalog.schema.table",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, checkpointTable: warehouse.meta.checkpoint.extra}}"],
            "ingestFiles.checkpointTable must be catalog.schema.table",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, quarantineTable: warehouse.bronze.events}}"],
            "ingestFiles target, quarantineTable and checkpointTable must name different tables",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, quarantineTable: warehouse.meta.audit, checkpointTable: warehouse.meta.audit}}"],
            "ingestFiles target, quarantineTable and checkpointTable must name different tables",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, formatOptions: nope}}"],
            "ingestFiles.formatOptions must be a mapping of option names to strings",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, formatOptions: {quote: 'x'}}}"],
            "ingestFiles.formatOptions accepts only delimiter, header, encoding, multiline and compression (found `quote`)",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, formatOptions: {" + many_options + "}}}"],
            "ingestFiles.formatOptions names at most 16 options",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, formatOptions: {header: '" + "x" * 257 + "'}}}"],
            "ingestFiles.formatOptions values are at most 256 characters",
        ),
        (
            ['{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, formatOptions: {header: "a\\\\b"}}}'],
            "ingestFiles.formatOptions values must not contain backslash or control characters",
        ),
        (
            ["{name: ingest, ingest-files: {format: json, target: warehouse.bronze.events, volume: landing, unknown: x}}"],
            "ingest-files accepts only volume, prefix, glob, format, target, mode, mergeKeys, schemaEvolution, quarantineTable, checkpointTable and formatOptions (found `unknown`)",
        ),
    ]
    for index, (tasks, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, tasks)
        problems = bundle.validate(directory)[0]
        assert problems[0][0] == "resources/gold.yaml (dev), task 'ingest'", problems
        assert expected in said(problems), problems


def test_a_spark_pipeline_task_validates_and_renders(tmp_path):
    """`spark-pipeline` (#80 S1b): a declared graph in a bundle directory, rendered as the body Nova takes."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop, refresh: full}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    assert bundle.validate(tmp_path, "prod")[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["tasks"] == [
        {
            "name": "build",
            "sparkPipeline": {
                "project": "spark/shop",
                "refresh": "full",
                "files": {"spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n"},
            },
            "writes": ["gold.shop.trips"],
        }
    ]
    assert specs[0]["ownerGroup"] == "sales"


def test_a_spark_pipeline_task_carries_its_graph_files(tmp_path):
    """`spark-pipeline` (#80 S2b): every file of the graph rides the task, `spark-pipeline.yml` at the root."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
            "spark/shop/sql/trips.sql": "select 1\n",
        },
    )
    problems, _, specs = bundle.render(tmp_path, "prod", "alice")
    assert problems == []
    assert specs[0]["tasks"][0]["sparkPipeline"]["files"] == {
        "spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        "sql/trips.sql": "select 1\n",
    }


def test_a_graph_file_symlink_is_refused(tmp_path):
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    (tmp_path / "secret.txt").write_text("x")
    (tmp_path / "spark/shop/linked.sql").symlink_to(tmp_path / "secret.txt")
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert specs == []
    assert "a symbolic link is not allowed: linked.sql" in said(problems)


def test_a_graph_file_that_is_not_utf8_text_is_refused(tmp_path):
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    (tmp_path / "spark/shop/sql").mkdir()
    (tmp_path / "spark/shop/sql/trips.sql").write_bytes(b"select \x00 1")
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert specs == []
    assert problems == [
        ("resources/gold.yaml (prod) (build)", "the graph file sql/trips.sql is not UTF-8 text")
    ]
    assert said(problems).endswith("the graph file sql/trips.sql is not UTF-8 text")


def test_a_spark_pipeline_task_needs_its_project_directory(tmp_path):
    make(
        tmp_path,
        resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: build, spark-pipeline: {project: spark/missing}}\n"},
        files=dict(TASK_FILES),
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0] == "resources/gold.yaml (dev), task 'build'"
    assert "project 'spark/missing' has no spark-pipeline.yml" in said(problems)


def test_a_spark_pipeline_task_project_stays_inside_the_bundle(tmp_path):
    make(
        tmp_path,
        resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: build, spark-pipeline: {project: sql/../spark/shop}}\n"},
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0] == "resources/gold.yaml (dev), task 'build'"
    assert "project must be a relative directory inside the bundle" in said(problems)


def test_a_spark_pipeline_yml_may_not_set_the_warehouse_keys(tmp_path):
    make(
        tmp_path,
        resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: build, spark-pipeline: {project: spark/shop}}\n"},
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\nstorage: warehouse\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0] == "resources/gold.yaml (dev), task 'build'"
    assert (
        "spark-pipeline.yml must not set catalog, database or storage: stardelt sets them at run time (#80)"
        in said(problems)
    )


def test_a_spark_pipeline_libraries_entry_needs_a_glob(tmp_path):
    """The CLI reads `{glob: {include: …}}`; a bare string passed every check and died in the pod (#1006)."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nlibraries: [tables.sql]\n"
            "configuration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0] == "resources/gold.yaml (dev), task 'build'"
    assert "libraries entries need glob.include" in said(problems)


@pytest.mark.parametrize(
    "include, refused",
    [
        ("*.sql", True),
        ("sql/*.sql", True),
        ("sql/**/*", True),
        ("sql/", True),
        ("**", True),
        ("/", True),
        ("sql/range_ten.sql", False),
        ("sql/**", False),
    ],
)
def test_a_spark_pipeline_libraries_pattern_must_be_a_file_or_a_folder(tmp_path, include, refused):
    """Spark's CLI refuses `*.sql`; the bundle must refuse it first (#1031)."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={
            **TASK_FILES,
            # the quotes matter: a YAML plain scalar may not start with `*` (an alias)
            "spark/shop/spark-pipeline.yml": "name: shop\nlibraries:\n"
            f'  - glob:\n      include: "{include}"\n'
            "configuration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    problems = bundle.validate(tmp_path)[0]
    if refused:
        assert problems, f"{include!r} passed validation"
        assert "must be a file path or a folder ending in /**" in said(problems)
        assert include in said(problems)
    else:
        assert not [p for p in problems if "glob.include" in p[1]]


@pytest.mark.parametrize("graph", ["# nothing yet\n", "[]\n", "- name: x\n"])
def test_a_spark_pipeline_yml_that_is_not_a_mapping_is_refused(tmp_path, graph):
    """A comment-only, empty or list graph is a problem, not an AttributeError (#972)."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": graph},
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0].endswith("task 'build'")
    assert "spark-pipeline.yml must be a mapping" in said(problems)


def test_a_spark_pipeline_yml_that_is_a_mapping_but_names_no_catalog_still_says_so(tmp_path):
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"
        },
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert "spark-pipeline.yml has no `spark.sql.catalog.gold.type` under configuration" in said(problems)


def test_a_spark_pipeline_task_needs_writes_for_its_target(tmp_path):
    make(
        tmp_path,
        resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: build, spark-pipeline: {project: spark/shop}}\n"},
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert problems[0][0] == "resources/gold.yaml (dev), task 'build'"
    assert "a spark-pipeline task needs writes: the catalog and schema the graph writes, as catalog.schema.table" in said(problems)


def test_a_spark_pipeline_task_has_one_catalog_and_schema(tmp_path):
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips, silver.shop.trips]}\n"
        },
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert "a spark-pipeline task writes into one catalog/schema, not gold.shop, silver.shop" in said(problems)


def test_a_spark_pipeline_yml_names_the_catalog_its_writes_use(tmp_path):
    make(
        tmp_path,
        resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.trips]}\n"},
        files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.silver.type: rest\n"},
    )
    problems = bundle.validate(tmp_path)[0]
    assert "spark-pipeline.yml has no `spark.sql.catalog.gold.type` under configuration: the graph's session would not know catalog gold" in said(problems)


def test_a_wap_pipeline_with_a_check_and_a_spark_writer_validates_and_renders(tmp_path):
    """`publish: wap` (#114, #797): a quality check and a Spark task that names the tables it writes."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\npublish: wap\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.daily]}\n"
            "  - {name: gate, quality: {checks: [{name: no_null_ids, sql: 'SELECT 1 WHERE 1=0'}]}}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    assert bundle.validate(tmp_path, "prod")[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["publish"] == "wap"
    assert specs[0]["tasks"][0]["writes"] == ["gold.shop.daily"]


def test_a_proposal_pipeline_validates_and_renders(tmp_path):
    """`publish: proposal` (#123, #2756): the wap task list, and deploy carries the mode."""
    make(
        tmp_path,
        resources={
            "gold.yaml": "name: shop-gold\npublish: proposal\ntasks:\n"
            "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.daily]}\n"
            "  - {name: gate, quality: {checks: [{name: no_null_ids, sql: 'SELECT 1 WHERE 1=0'}]}}\n"
        },
        files={
            **TASK_FILES,
            "spark/shop/spark-pipeline.yml": "name: shop\nconfiguration:\n  spark.sql.catalog.gold.type: rest\n",
        },
    )
    assert bundle.validate(tmp_path, "prod")[0] == []
    problems, mode, specs = bundle.render(tmp_path, "prod", "alice")
    assert (problems, mode) == ([], "production")
    assert specs[0]["publish"] == "proposal"


@pytest.mark.parametrize("publish", ["wap", "proposal"])
def test_publish_wap_needs_a_check_and_a_writer(tmp_path, publish):
    sentence = (
        "publish: wap needs a task list with a quality task that has a check "
        "and a spark-pipeline or notebook task with writes"
    )
    rows = [
        # no quality task at all
        "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.daily]}\n",
        # a quality task without a check
        "  - {name: build, spark-pipeline: {project: spark/shop}, writes: [gold.shop.daily]}\n"
        "  - {name: gate, quality: {checks: []}}\n",
        # a check but no task that writes
        "  - {name: gate, quality: {checks: [{name: c, sql: 'select 1'}]}}\n",
    ]
    for index, tasks in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        make(
            directory,
            resources={"gold.yaml": f"name: shop-gold\npublish: {publish}\ntasks:\n" + tasks},
            files={**TASK_FILES, "spark/shop/spark-pipeline.yml": "name: shop\n"},
        )
        assert sentence in said(bundle.validate(directory)[0]), tasks


def test_publish_must_be_direct_wap_or_proposal(tmp_path):
    task_bundle(tmp_path, ["{name: build, sql: select 1}"], extra="publish: maybe\n")
    assert "resources/gold.yaml (dev): publish must be direct, wap or proposal" in said(bundle.validate(tmp_path)[0])
    only = tmp_path / "direct"
    only.mkdir()
    task_bundle(only, ["{name: build, sql: select 1}"], extra="publish: direct\n")
    assert bundle.validate(only, "prod")[0] == []

    proposal = tmp_path / "proposal"
    proposal.mkdir()
    task_bundle(
        proposal,
        [
            "{name: build, notebook: {file: notebooks/explore.ipynb}, writes: [gold.shop.t]}",
            "{name: gate, quality: {checks: [{name: c, sql: 'select 1'}]}}",
        ],
        extra="publish: proposal\n",
    )
    assert bundle.validate(proposal, "prod")[0] == []


def test_writes_are_up_to_16_catalog_schema_tables_of_a_declaring_task(tmp_path):
    bad_table = tmp_path / "bad-table"
    bad_table.mkdir()
    task_bundle(bad_table, ["{name: build, notebook: {file: notebooks/explore.ipynb}, writes: [gold.shop]}"])
    assert "writes must be a list of at most 16 tables, each catalog.schema.table" in said(bundle.validate(bad_table)[0])

    too_many = tmp_path / "too-many"
    too_many.mkdir()
    task_bundle(
        too_many,
        [
            "{name: build, notebook: {file: notebooks/explore.ipynb}, writes: ["
            + ", ".join(f"gold.shop.t{index}" for index in range(17))
            + "]}"
        ],
    )
    assert "writes must be a list of at most 16 tables, each catalog.schema.table" in said(bundle.validate(too_many)[0])

    quality = tmp_path / "quality"
    quality.mkdir()
    task_bundle(quality, ["{name: build, quality: {checks: [{name: c, sql: 'select 1'}]}, writes: [gold.shop.daily]}"])
    assert "only a sql, notebook or spark-pipeline task declares writes" in said(bundle.validate(quality)[0])

    notebook = tmp_path / "notebook"
    notebook.mkdir()
    task_bundle(notebook, ["{name: build, notebook: {file: notebooks/explore.ipynb}, writes: [gold.shop.daily]}"])
    assert bundle.validate(notebook, "prod")[0] == []


def test_a_sql_task_may_declare_the_tables_it_writes(tmp_path):
    resources = {
        "load.yaml": (
            "name: load\nownerGroup: sales\ntasks:\n"
            "  - {name: load, sql: 'create or replace table gold.shop.t as select 1', writes: [gold.shop.t]}\n"
        )
    }
    problems, _, resolved = bundle.validate(make(tmp_path, resources=resources))
    assert problems == [], said(problems)
    _, _, specs = bundle.render(make(tmp_path, resources=resources), "prod")
    assert specs[0]["tasks"][0]["writes"] == ["gold.shop.t"]


def test_a_wap_pipeline_needs_a_pod_writer_even_when_a_sql_task_writes(tmp_path):
    resources = {
        "load.yaml": (
            "name: load\nownerGroup: sales\npublish: wap\ntasks:\n"
            "  - {name: load, sql: 'create or replace table gold.shop.t as select 1', writes: [gold.shop.t]}\n"
            "  - {name: check, quality: {checks: [{name: rows, sql: 'select * from gold.shop.t where false'}]}, dependsOn: [load]}\n"
        )
    }
    problems, _, _ = bundle.validate(make(tmp_path, resources=resources))
    assert "publish: wap needs a task list with a quality task that has a check and a spark-pipeline or notebook task with writes" in said(problems)


def test_a_wap_pipeline_refuses_a_sql_task_that_writes_beside_a_notebook_writer(tmp_path):
    task_bundle(
        tmp_path,
        [
            "{name: build, notebook: {file: notebooks/explore.ipynb}, writes: [gold.shop.snapshot]}",
            "{name: load, sql: 'create or replace table gold.shop.t as select 1', writes: [gold.shop.t]}",
            "{name: gate, quality: {checks: [{name: rows, sql: 'select * from gold.shop.snapshot where false'}]}}",
        ],
        extra="publish: wap\n",
    )
    assert (
        "publish: wap moves main from the audit branch, so a sql task cannot declare writes: only a notebook or spark-pipeline task writes under wap"
        in said(bundle.validate(tmp_path)[0])
    )


def test_dbt_task_rules_are_reported(tmp_path):
    needs_select = "a dbt task needs exactly one of select (one dbt selector) and batches (a list of 1 to 8 selectors, run in order)"
    rows = [
        (["{name: x, dbt: {project: Dbt, select: tag:marts}}"], "a dbt task needs project: a project under /opt/dbt/projects, or `<name>/` for a top-level directory of this bundle"),
        (["{name: x, dbt: {project: shop, select: tag:marts, batches: [tag:marts]}}"], needs_select),
        (["{name: x, dbt: {project: shop}}"], needs_select),
        (["{name: x, dbt: {project: shop, select: tag:marts, vars: {when: 3}}}"], "dbt vars must be a mapping of string values"),
        (["{name: x, dbt: {project: shop, select: tag:marts, model: x}}"], "dbt tasks accept only project, select, batches, threads and vars (found `model`)"),
    ]
    for index, (tasks, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, tasks)
        problems = bundle.validate(directory)[0]
        assert problems[0][0] == "resources/gold.yaml (dev), task 'x'"
        assert expected in said(problems), problems


def test_a_top_level_dbt_is_refused_with_the_task_sentence(tmp_path):
    task_bundle(tmp_path, ["{name: build, sql: select 1}"], extra="dbt: {project: shop, select: tag:marts}\n")
    assert "a dbt run is a task: put it under tasks: with a name" in said(bundle.validate(tmp_path)[0])


def test_a_task_problem_names_the_file_and_the_task(tmp_path):
    task_bundle(tmp_path, ["{name: customer_ltv, sql: select 1, sqlFile: sql/schema.sql}"])
    problems, _, _ = bundle.validate(tmp_path, "prod")
    assert problems[0][0] == "resources/gold.yaml (prod), task 'customer_ltv'"
    assert problems[0][1] == "give exactly one of sql, sqlFile, notebook, dbt, quality, python, spark-pipeline, delta-snapshot, delta-copy or ingest-files"


def test_task_rules_are_reported(tmp_path):
    rows = [
        (["{name: x, sql: select 1, sqlFile: sql/schema.sql}"], "task 'x': give exactly one of sql, sqlFile, notebook, dbt, quality, python, spark-pipeline, delta-snapshot, delta-copy or ingest-files"),
        (["{name: x, sql: select 1}", "{name: x, sql: select 2}"], "the name is used twice"),
        (["{name: x, sql: select 1, dependsOn: [nope]}"], "dependsOn names 'nope'"),
        (["{name: a, sql: select 1, dependsOn: [b]}", "{name: b, sql: select 2, dependsOn: [a]}"], "dependsOn is a cycle"),
        (["{name: x, sqlFile: sql/nope.sql}"], "is not among the bundle's files"),
        ([f"{{name: t{index}, sql: select 1}}" for index in range(31)], "at most 30 tasks"),
        (
            [*(f"{{name: dep{index}, sql: select 1}}" for index in range(9)), "{name: x, sql: select 1, dependsOn: [dep0, dep1, dep2, dep3, dep4, dep5, dep6, dep7, dep8]}"],
            "at most 8 dependsOn entries",
        ),
    ]
    for index, (tasks, expected) in enumerate(rows):
        directory = tmp_path / f"row{index}"
        directory.mkdir()
        task_bundle(directory, tasks)
        problems = said(bundle.validate(directory)[0])
        assert expected in problems, problems


def test_a_task_sql_file_with_two_statements_is_refused(tmp_path):
    files = dict(TASK_FILES, **{"sql/two.sql": "CREATE SCHEMA IF NOT EXISTS a.b;\nCREATE TABLE a.b.c (x int);\n"})
    make(tmp_path, resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: pair, sqlFile: sql/two.sql}\n"}, files=files)
    problems = said(bundle.validate(tmp_path)[0])
    assert "resources/gold.yaml (dev), task 'pair': one statement per task" in problems


def test_a_semicolon_inside_a_string_and_a_trailing_one_are_one_statement(tmp_path):
    files = dict(TASK_FILES, **{"sql/quoted.sql": "SELECT ';' AS x;\n"})
    make(tmp_path, resources={"gold.yaml": "name: shop-gold\ntasks:\n  - {name: quoted, sqlFile: sql/quoted.sql}\n"}, files=files)
    assert bundle.validate(tmp_path)[0] == []


def test_a_pipeline_cannot_give_both_tasks_and_one_source(tmp_path):
    task_bundle(tmp_path, ["{name: x, sql: select 1}"], extra="sql: select 1\n")
    assert "give tasks, or one of sql, sqlFile or notebook — not both" in said(bundle.validate(tmp_path)[0])


def test_a_pipeline_description_validates_and_round_trips(tmp_path):
    """`spec.description` (#327): the validator leaves the key alone, and `generate` keeps it.

    The bundle has no allowlist for pipeline keys, so a description needs no code here; a test
    proves it instead.
    """
    described = "name: load\ndescription: Loads the shop's bronze layer\nsqlFile: sql/load.sql\n"
    (tmp_path / "validated").mkdir()
    assert bundle.validate(make(tmp_path / "validated", resources={"load.yaml": described}))[0] == []

    class Nova:
        """The one call `generate` makes: the pipeline as Nova returns it."""

        def call(self, method, path=None):
            assert (method, path) == ("pipelines_spec", {"namespace": "stardelt", "name": "daily"})
            return {
                "managedBy": "nova",
                "editable": True,
                "document": {
                    "name": "daily",
                    "ownerGroup": "sales",
                    "description": "Loads the shop's bronze layer",
                    "sql": "select 1",
                },
            }

    directory = tmp_path / "round-trip"
    directory.mkdir()
    bundle.generate(Nova(), make(directory), "stardelt", "daily")
    text = (directory / "resources" / "daily.yaml").read_text()
    assert yaml.safe_load(text)["description"] == "Loads the shop's bronze layer"
    assert "description" in text


def test_generate_writes_a_dbt_task_list(tmp_path):
    class Nova:
        """The one call `generate` makes: a task list with a statement, a dependency and a dbt run."""

        def call(self, method, path=None):
            assert (method, path) == ("pipelines_spec", {"namespace": "stardelt", "name": "daily"})
            return {
                "managedBy": "nova",
                "editable": False,
                "document": {
                    "name": "daily",
                    "ownerGroup": "sales",
                    "tasks": [
                        {"name": "load", "sql": "select 1"},
                        {"name": "build", "dependsOn": ["load"], "dbt": {"project": "shop", "batches": ["tag:seed"], "threads": 4}},
                    ],
                },
            }

    directory = tmp_path / "task-list"
    directory.mkdir()
    bundle.generate(Nova(), make(directory), "stardelt", "daily")
    written = yaml.safe_load((directory / "resources" / "daily.yaml").read_text())
    assert written["tasks"][1]["dbt"] == {"project": "shop", "batches": ["tag:seed"], "threads": 4}
    assert (directory / "sql" / "daily-load.sql").read_text() == "select 1\n"
    assert bundle.validate(directory)[0] == []


def test_generate_writes_a_notebook_task_list(tmp_path):
    content = {"cells": [], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}

    class Nova:
        """The two calls `generate` makes: the spec, then the stored notebook."""

        def call(self, method, path=None, query=None):
            if method == "pipelines_spec":
                assert path == {"namespace": "stardelt", "name": "daily"}
                assert query is None
                return {
                    "managedBy": "nova",
                    "editable": False,
                    "document": {
                        "name": "daily",
                        "ownerGroup": "sales",
                        "tasks": [{"name": "nb", "notebook": {"name": "a.ipynb", "objectVersion": "v1"}}],
                    },
                }
            assert method == "notebooks_content"
            assert (path, query) == ({"group": "sales", "name": "a.ipynb"}, {"version": "v1"})
            return content

    directory = tmp_path / "notebook-task"
    directory.mkdir()
    written = bundle.generate(Nova(), make(directory), "stardelt", "daily")
    assert written == ["notebooks/daily-nb.ipynb", "resources/daily.yaml"]
    assert json.loads((directory / "notebooks" / "daily-nb.ipynb").read_text()) == content
    spec = yaml.safe_load((directory / "resources" / "daily.yaml").read_text())
    assert spec == {"name": "daily", "tasks": [{"name": "nb", "notebook": {"file": "notebooks/daily-nb.ipynb"}}]}
    assert bundle.validate(directory)[0] == []


def _git(directory, *args):
    subprocess.run(["git", "-C", str(directory), *args], check=True, capture_output=True, text=True)


def test_source_of_a_committed_file(tmp_path):
    if not shutil.which("git"):
        pytest.skip("git is not installed")
    _git(tmp_path, "init")
    notebook = tmp_path / "notes" / "a.ipynb"
    notebook.parent.mkdir()
    notebook.write_text("{}")
    _git(tmp_path, "remote", "add", "origin", "git@github.com:acme/repo.git")
    _git(tmp_path, "-c", "user.name=t", "-c", "user.email=t@t", "add", "-A")
    _git(tmp_path, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "one")
    commit = subprocess.run(["git", "-C", str(tmp_path), "rev-parse", "HEAD"], capture_output=True, text=True, check=True).stdout.strip()

    assert bundle.source_of(notebook) == {
        "repository": "https://github.com/acme/repo",
        "commit": commit,
        "path": "notes/a.ipynb",
        "clean": True,
    }

    notebook.write_text("{} ")
    assert bundle.source_of(notebook)["clean"] is False


def test_source_of_outside_a_repository_is_none(tmp_path):
    if not shutil.which("git"):
        pytest.skip("git is not installed")
    directory = tmp_path / "plain"
    directory.mkdir()
    (directory / "a.ipynb").write_text("{}")
    assert bundle.source_of(directory / "a.ipynb") is None


def test_a_notebook_pipeline_keeps_its_connection_when_the_version_is_pinned():
    spec = {"name": "load", "notebook": {"file": "notebooks/explore.ipynb", "connection": "rnacentral", "params": '{"a": "1"}'}}
    pinned = bundle._pinned(spec, None, spec["notebook"], {"objectVersion": "0f1e2d3c"})
    assert pinned["notebook"] == {"name": "explore.ipynb", "objectVersion": "0f1e2d3c", "params": '{"a": "1"}', "connection": "rnacentral"}
    assert bundle._pinned({"name": "load", "notebook": {"file": "notebooks/explore.ipynb"}}, None, {"file": "notebooks/explore.ipynb"}, {"objectVersion": "0f1e2d3c"})["notebook"] == {
        "name": "explore.ipynb",
        "objectVersion": "0f1e2d3c",
    }


def test_a_notebook_connection_must_be_a_connection_name(tmp_path):
    files = {"sql/load.sql": "select 1", "notebooks/explore.ipynb": "{}"}
    for connection in ("rnacentral", "crm-db-2"):
        problems = bundle.validate(make(tmp_path, resources={"load.yaml": f"name: load\nnotebook: {{file: notebooks/explore.ipynb, connection: {connection}}}\n"}, files=dict(files)))[0]
        assert problems == [], connection
    for connection in ("RNAcentral", "a_b"):
        resources = {"load.yaml": f"name: load\nnotebook: {{file: notebooks/explore.ipynb, connection: {connection}}}\n"}
        problems = bundle.validate(make(tmp_path, resources=resources, files=dict(files)))[0]
        assert any("notebook.connection is a Connection name" in message for _, message in problems), problems


def test_a_password_in_a_bundle_file_is_a_warning_and_not_a_problem(tmp_path):
    make(tmp_path, files={
        "sql/load.sql": "select 1",  # created by the test (new)
        "notebooks/explore.ipynb": "{}",  # created by the test (new)
        "sql/leak.sql": "select * from x where password = 'hunter2hunter2'",  # created by the test (new)
    })
    problems, warnings, _ = bundle.validate(tmp_path)
    assert problems == []
    assert warnings == [
        "sql/leak.sql: looks like it holds password; a bundle file is delivered to every stage, so keep it in a Connection",
        "variable 'unused' is declared but no pipeline file uses it",
    ]


def test_a_private_key_in_a_notebook_is_a_warning(tmp_path):
    make(tmp_path, files={
        "sql/load.sql": "select 1",  # created by the test (new)
        "notebooks/explore.ipynb": '{"cells": [{"source": "-----BEGIN RSA PRIVATE KEY-----"}]}',  # created by the test (new)
    })
    problems, warnings, _ = bundle.validate(tmp_path)
    assert problems == []
    assert warnings == [
        "notebooks/explore.ipynb: looks like it holds a private key; a bundle file is delivered to every stage, so keep it in a Connection",
        "variable 'unused' is declared but no pipeline file uses it",
    ]


def test_the_command_prints_the_credential_warning_and_exits_zero(tmp_path):
    make(tmp_path, files={
        "sql/load.sql": "select 1",  # created by the test (new)
        "notebooks/explore.ipynb": "{}",  # created by the test (new)
        "sql/leak.sql": "api_key = 'abcdefgh1234'",  # created by the test (new)
    })
    out, err = io.StringIO(), io.StringIO()
    code = cli.main(["bundle", "validate", str(tmp_path)], environ={}, stdout=out, stderr=err)
    assert code == 0
    assert "stardelt: warning: sql/leak.sql: looks like it holds api_key" in err.getvalue()
