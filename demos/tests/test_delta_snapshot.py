"""A `delta-snapshot` task: its pod environment, arguments, runner and operator.

The pure parts (`snapshot_arguments`, `pod_env`, `RUNNER`) import no Airflow, so most of this
file runs in the plain pytest job. The operator itself needs the Kubernetes provider, so the
tests that build it importorskip it.
"""
from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

pytest.importorskip("kubernetes")

from stardelt_pipelines import delta_snapshot  # noqa: E402
from stardelt_pipelines.delta_snapshot import (  # noqa: E402
    CATALOG_TOKEN_AUDIENCE,
    CATALOG_TOKEN_DIR,
    DEFAULT_IMAGE,
    RUNNER,
    S3_SECRET,
    pod_env,
    snapshot_arguments,
)


def test_the_arguments_are_never_a_shell_string():
    source = "s3://lake/$(id);x"
    target = "warehouse.gold.events"
    target_location = "s3://lake/iceberg/events"
    args = snapshot_arguments(source, target, target_location)
    assert args == [
        "/usr/local/bin/stardelt-delta-snapshot",
        "--source",
        source,
        "--target",
        target,
        "--target-location",
        target_location,
    ]
    # A call-path value appears as one argv element, never inside a command string.
    assert args.count(source) == 1
    assert sum(source in item for item in args) == 1


def test_the_runner_is_a_bash_script_without_eval(tmp_path):
    assert "set -euo pipefail" in RUNNER
    assert '"$@"' in RUNNER
    assert "eval" not in RUNNER
    assert "/var/run/secrets/stardelt-catalog/token" in RUNNER
    path = tmp_path / "runner.sh"
    path.write_text(RUNNER)
    done = subprocess.run(["bash", "-n", str(path)], capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


def test_pod_env_normalises_the_catalog_root_and_maps_s3_to_the_secret():
    for catalog_uri in (
        "http://lakekeeper.test:8181",
        "http://lakekeeper.test:8181/catalog",
    ):
        env = pod_env(catalog_uri=catalog_uri, target="gold.events.t")
        by_name = {item.name: item for item in env}
        assert by_name["CATALOG_URI"].value == "http://lakekeeper.test:8181/catalog"
        assert by_name["WAREHOUSE"].value == "gold"
        assert by_name["HOME"].value == "/tmp"
        assert by_name["PYTHONUNBUFFERED"].value == "1"
        for name, key in (
            ("S3_ENDPOINT", "endpoint"),
            ("S3_REGION", "region"),
            ("S3_ACCESS_KEY", "access-key"),
            ("S3_SECRET_KEY", "secret-key"),
        ):
            assert by_name[name].value is None
            reference = by_name[name].value_from.secret_key_ref
            assert reference.name == S3_SECRET
            assert reference.key == key
        assert "CATALOG_TOKEN" not in by_name
        for item in env:
            assert item.name != "CATALOG_TOKEN"
            if isinstance(item.value, str):
                assert "CATALOG_TOKEN" not in item.value


def operator(**overrides):
    values = dict(
        task_id="snap",
        pipeline="daily",
        owner_group="analytics",
        source="s3://lake/delta/events",
        target="warehouse.gold.events",
        target_location="s3://lake/iceberg/events",
        principal_sa="sp-pipeline-analytics",
        namespace="stardelt",
    )
    values.update(overrides)
    return delta_snapshot.DeltaSnapshotPodOperator(**values)


def test_the_pod_runs_the_principal_and_mounts_the_projected_token(monkeypatch):
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    captured = {}

    def fake_execute(self, context):
        captured.update(
            image=self.image,
            image_pull_policy=self.image_pull_policy,
            cmds=list(self.cmds),
            arguments=list(self.arguments),
            env_vars=list(self.env_vars),
            service_account_name=self.service_account_name,
            volumes=list(self.volumes),
            volume_mounts=list(self.volume_mounts),
            automount_service_account_token=self.automount_service_account_token,
        )

    monkeypatch.setattr(
        delta_snapshot.KubernetesPodOperator, "execute", fake_execute
    )
    monkeypatch.delenv(delta_snapshot.IMAGE_ENV, raising=False)
    operator().execute({})
    assert captured["image"] == DEFAULT_IMAGE
    assert captured["image_pull_policy"] == "Always"
    assert captured["cmds"][:2] == ["/bin/bash", "-c"]
    assert captured["cmds"][2] == RUNNER
    assert captured["arguments"] == snapshot_arguments(
        "s3://lake/delta/events",
        "warehouse.gold.events",
        "s3://lake/iceberg/events",
    )
    assert captured["service_account_name"] == "sp-pipeline-analytics"
    assert captured["automount_service_account_token"] is False
    names = [item.name for item in captured["env_vars"]]
    assert "CATALOG_TOKEN" not in names
    assert "CATALOG_URI" in names and "WAREHOUSE" in names
    volumes = {volume.name: volume for volume in captured["volumes"]}
    assert set(volumes) == {"catalog-token", "tmp"}
    projection = volumes["catalog-token"].projected.sources[0].service_account_token
    assert projection.audience == CATALOG_TOKEN_AUDIENCE
    assert projection.expiration_seconds == 3600
    assert projection.path == "token"
    mounts = {mount.name: mount.mount_path for mount in captured["volume_mounts"]}
    assert mounts["catalog-token"] == CATALOG_TOKEN_DIR
    assert mounts["tmp"] == "/tmp"

    monkeypatch.setenv(delta_snapshot.IMAGE_ENV, "registry.example/delta-snapshot:test")
    operator().execute({})
    assert captured["image"] == "registry.example/delta-snapshot:test"


def test_the_built_pod_turns_service_links_off(monkeypatch):
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    pod = SimpleNamespace(spec=SimpleNamespace(enable_service_links=True))
    monkeypatch.setattr(
        delta_snapshot.KubernetesPodOperator,
        "build_pod_request_obj",
        lambda self, context=None, **kwargs: pod,
    )
    built = operator().build_pod_request_obj()
    assert built.spec.enable_service_links is False
