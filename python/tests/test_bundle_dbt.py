"""A dbt project that is a directory of the bundle (#1894 B): ``project: <name>/`` validates, packs into a
reproducible archive, publishes it to the pipeline-files route and pins its version and sha256. No network."""

import gzip
import hashlib
import io
import json
import os
import tarfile

from stardelt import bundle
from tests.test_api import FakeResponse
from tests.test_bundle import said
from tests.test_bundle_diff import CREATE, DEPLOY_PLAN, ME, run

BUNDLE = """
bundle: {name: shop-el, ownerGroup: demo}
include: [resources/*.yaml]
targets:
  dev: {mode: development}
  prod: {mode: production, runAs: pipeline-demo}
"""
CONFIG = "name: shop\nversion: '1.0'\n"
PROFILE = "shop:\n  target: dev\n  outputs:\n    dev: {type: trino, method: jwt, jwt_token: \"{{ env_var('DBT_TRINO_JWT') }}\"}\n"
TASK = "{name: build, dbt: {project: shop/, select: 'tag:load'}}"


def make(tmp_path, project=None, task=TASK, resources=None):
    """A bundle whose one pipeline runs the dbt project ``shop/``; ``project`` is ``{relative: text}``."""
    (tmp_path / "bundle.yaml").write_text(BUNDLE)
    (tmp_path / "resources").mkdir(exist_ok=True)
    default = {"shop.yaml": "name: shop\ntasks:\n  - " + task + "\n"}
    for name, text in (resources if resources is not None else default).items():
        (tmp_path / "resources" / name).write_text(text)
    for name, text in ({"dbt_project.yml": CONFIG, "profiles.yml": PROFILE} if project is None else project).items():
        path = tmp_path / "shop" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return tmp_path


def problems(tmp_path):
    return bundle.validate(tmp_path, "prod")[0]


def test_a_project_directory_validates_and_renders(tmp_path):
    make(tmp_path)
    assert problems(tmp_path) == []
    rendered, _, specs = bundle.render(tmp_path, "prod")
    assert rendered == []
    assert specs[0]["tasks"][0]["dbt"] == {"project": "shop/", "select": "tag:load"}


def test_a_project_directory_that_is_not_there_is_refused(tmp_path):
    make(tmp_path, project={})
    assert "the dbt project shop/ has no dbt_project.yml" in said(problems(tmp_path))


def test_a_project_directory_without_dbt_project_yml_is_refused(tmp_path):
    make(tmp_path, project={"models/a.sql": "select 1\n"})
    assert "the dbt project shop/ has no dbt_project.yml" in said(problems(tmp_path))


def test_a_symbolic_link_inside_the_project_is_refused(tmp_path):
    make(tmp_path)
    os.symlink(tmp_path / "shop" / "dbt_project.yml", tmp_path / "shop" / "linked.yml")
    assert "a symbolic link is not allowed: linked.yml" in said(problems(tmp_path))


def test_a_project_that_declares_packages_must_vendor_them(tmp_path):
    make(tmp_path, project={"dbt_project.yml": CONFIG, "profiles.yml": PROFILE, "packages.yml": "- package: dbt-labs/dbt_utils\n"})
    assert "the project declares packages: vendor them in shop/dbt_packages/ (the deploy has no network)" in said(problems(tmp_path))
    (tmp_path / "shop" / "dbt_packages" / "dbt_utils").mkdir(parents=True)
    (tmp_path / "shop" / "dbt_packages" / "dbt_utils" / "dbt_project.yml").write_text(CONFIG)
    assert problems(tmp_path) == []


def test_project_version_is_the_deploys_never_the_authors(tmp_path):
    make(tmp_path, task="{name: build, dbt: {project: shop, select: 'tag:load', projectVersion: v7}}")
    assert "dbt tasks accept only project, select, batches, threads and vars (found `projectVersion`)" in said(problems(tmp_path))


def test_the_archive_is_byte_identical_across_runs_and_mtimes(tmp_path):
    make(tmp_path, project={"dbt_project.yml": CONFIG, "models/a.sql": "select 1\n", "models/b.sql": "select 2\n"})
    first, sha = bundle._dbt_archive(tmp_path, "shop")
    second, again = bundle._dbt_archive(tmp_path, "shop")
    assert first == second and sha == again
    assert sha == hashlib.sha256(first).hexdigest()
    assert first[:2] == b"\x1f\x8b"
    os.utime(tmp_path / "shop" / "dbt_project.yml", (1, 1))
    moved, moved_sha = bundle._dbt_archive(tmp_path, "shop")
    assert (moved, moved_sha) == (first, sha), "an mtime is not part of the archive"
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(first)), mode="r") as archive:
        assert archive.getnames() == ["dbt_project.yml", "models/a.sql", "models/b.sql"]
        assert [(member.mtime, member.uid, member.gid, member.mode) for member in archive.getmembers()] == [
            (0, 0, 0, 0o644)
        ] * 3


def test_a_plan_publishes_the_archive_and_names_it(tmp_path):
    make(tmp_path)
    archive, sha = bundle._dbt_archive(tmp_path, "shop")
    answer = FakeResponse(payload={"name": "shop.tar.gz", "group": "demo", "objectVersion": "", "sha256": sha, "unchanged": False})
    code, out, _, session = run(["bundle", "plan", str(tmp_path), "-t", "prod"], ME, answer)
    assert code == 0
    assert [json.loads(line) for line in out.splitlines()] == [
        {"action": "would-publish", "name": "shop", "dbt": "demo/shop.tar.gz", "kind": "Pipeline"}
    ]
    method, url, sent = session.calls[1]
    assert (method, url.removeprefix("https://nova.example")) == ("POST", "/api/pipeline-files/demo/shop.tar.gz")
    assert sent["params"] == {"dryRun": "true"}
    assert sent["headers"]["Content-Type"] == "application/gzip"
    assert sent["data"] == archive, "the plan publishes the same bytes the deploy does"


def test_an_unchanged_archive_pins_its_version_and_sha256(tmp_path):
    make(tmp_path)
    _, sha = bundle._dbt_archive(tmp_path, "shop")
    same = FakeResponse(payload={"name": "shop.tar.gz", "group": "demo", "objectVersion": "v7", "sha256": sha, "unchanged": True})
    check = {"ok": True, "action": "update", "errors": [], "changes": ["tasks"], "nextRuns": []}
    code, out, _, session = run(["bundle", "plan", str(tmp_path), "-t", "prod"], ME, same, FakeResponse(payload=check))
    assert code == 0
    assert [json.loads(line) for line in out.splitlines()] == [
        {"action": "would-update", "name": "shop", "changes": ["tasks"], "kind": "Pipeline"}
    ]
    assert session.calls[2][2]["json"]["tasks"][0]["dbt"] == {
        "project": "shop",
        "select": "tag:load",
        "projectVersion": "v7",
        "projectSha256": sha,
    }


def test_a_deploy_publishes_the_archive_and_records_its_sha256(tmp_path):
    make(tmp_path)
    archive, sha = bundle._dbt_archive(tmp_path, "shop")
    new = FakeResponse(payload={"name": "shop.tar.gz", "group": "demo", "objectVersion": "", "sha256": sha, "unchanged": False})
    stored = FakeResponse(payload={"name": "shop.tar.gz", "group": "demo", "objectVersion": "v8", "sha256": sha, "unchanged": False})
    listing = FakeResponse(payload={"pipelines": [{"name": "shop", "namespace": "stardelt"}]})
    code, out, _, session = run(
        ["bundle", "deploy", str(tmp_path), "-t", "prod"],
        ME, new, stored, FakeResponse(payload=CREATE), FakeResponse(payload=DEPLOY_PLAN),
        FakeResponse(payload={"pipelines": []}), FakeResponse(payload={}), listing,
        FakeResponse(201, {"id": 7, "bundle": "shop-el", "target": "prod", "status": "applied"}),
    )
    assert code == 0
    assert [json.loads(line) for line in out.splitlines()] == [
        {"action": "published", "name": "shop", "dbt": "demo/shop.tar.gz", "objectVersion": "v8", "sha256": sha, "kind": "Pipeline"},
        {"action": "created", "name": "shop", "kind": "Pipeline"},
        {"action": "recorded", "id": 7},
    ]
    real = session.calls[2][2]
    assert "params" not in real, "the second publish is a real one"
    assert real["data"] == archive
    record = session.calls[-1][2]["json"]
    assert {"path": "shop.tar.gz", "sha256": sha} in record["files"]
    assert record["resources"][0]["tasks"][0]["dbt"]["projectVersion"] == "v8"


def test_an_archive_over_20_mib_is_refused_and_nothing_is_published(tmp_path):
    make(tmp_path)
    (tmp_path / "shop" / "big.csv").write_bytes(os.urandom(21 * 1024 * 1024))
    code, out, err, session = run(["bundle", "plan", str(tmp_path), "-t", "prod"], ME)
    assert code == 2 and out == ""
    assert "a dbt project archive must be 20 MiB or smaller" in err
    assert [method for method, _, _ in session.calls] == ["GET"], "only the sign-in lookup"


def test_a_project_without_its_profile_is_refused(tmp_path):
    make(tmp_path, project={"dbt_project.yml": CONFIG})
    assert (
        "the dbt project shop/ has no profiles.yml (its profile reads DBT_TRINO_JWT, DBT_TRINO_HOST and DBT_TRINO_CA)"
        in said(problems(tmp_path))
    )
