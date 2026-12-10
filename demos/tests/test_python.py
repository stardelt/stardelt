"""A `python` task's pod: the published `.py` file, run by the python wrapper, no upload.

Both cases build the pod with Airflow's Kubernetes provider, exactly as the loader does, so each
skips when the provider is absent (the plain pytest job) — the loader image and the dev cluster
have it.
"""
import logging
from datetime import datetime, timezone

import pytest
from stardelt_pipelines import notebook
from stardelt_pipelines.python import PythonPodOperator

PROVIDER = "airflow.providers.cncf.kubernetes"

RUN_ID = "manual__2026-12-02T03:00:00+00:00"
RUN_AFTER = datetime(2026, 12, 2, 3, 0, tzinfo=timezone.utc)

GET_KEY = "analytics/clean.py"


class DagRun:
    dag_id = "stardelt__pytest"
    run_id = RUN_ID
    run_after = RUN_AFTER
    conf = {}


def context():
    return {"dag_run": DagRun(), "logical_date": None}


class FakeS3:
    """The boto3 client a presign call needs, and a record of every call."""

    def __init__(self):
        self.calls = []

    def generate_presigned_url(self, operation, Params, ExpiresIn):
        self.calls.append((operation, dict(Params), ExpiresIn))
        return f"https://s3.example/{Params['Key']}?X-Amz-Signature=canary"


def fake_client(client):
    """The seam `_s3_client` provides: a pre-signing client, no hook machinery."""
    return lambda conn_id: client


def operator(**overrides):
    """A `PythonPodOperator` with the pod settings the loader would give it."""
    kwargs = {
        "task_id": "clean",
        "pipeline": "pytest",
        "owner_group": "analytics",
        "python_file": "clean.py",
        "object_version": "version-1",
        "task_params": {"limit": "5"},
        "pipeline_params": {"region": "eu"},
        "principal_secret": "sp-pipeline-analytics",
        "principal_sa": "sp-pipeline-analytics",
        "namespace": "stardelt",
    }
    kwargs.update(overrides)
    return PythonPodOperator(**kwargs)


def set_contract(monkeypatch):
    monkeypatch.setenv("PIPELINE_NOTEBOOK_IMAGE", "ghcr.io/stardelt/jupyter-singleuser@sha256:aaa")
    monkeypatch.setenv("PIPELINE_NOTEBOOK_BUCKET", "notebooks")
    monkeypatch.setenv("PIPELINE_NOTEBOOK_TRINO_CA_SECRET", "trino-ca")
    monkeypatch.setenv("PIPELINE_TRINO_URL", "https://trino:8443")
    monkeypatch.setenv("PIPELINE_TOKEN_URL", "https://id.example/realms/stardelt/token")


def test_the_python_pod_runs_the_python_wrapper():
    pytest.importorskip(PROVIDER)
    op = operator()
    assert op.cmds == ["python3", "-m", "stardelt.python_run"]
    assert op.ENV_PREFIX == "PYTHON"
    assert op.executed_copy is False


def test_the_python_pod_signs_only_the_get(monkeypatch, caplog):
    pytest.importorskip(PROVIDER)
    set_contract(monkeypatch)
    s3 = FakeS3()
    monkeypatch.setattr(notebook, "_s3_client", fake_client(s3))
    ran = {}

    def fake_execute(self, context):
        ran["pod"] = list(self.env_vars)

    monkeypatch.setattr(notebook.KubernetesPodOperator, "execute", fake_execute)
    caplog.set_level(logging.DEBUG)

    operator().execute(context())

    # Nothing is uploaded: one GET of the pinned version, and no PUT call at all.
    assert len(s3.calls) == 1
    operation, params, expires = s3.calls[0]
    assert (operation, expires) == ("get_object", 7200)
    assert params["Key"] == GET_KEY
    assert params["VersionId"] == "version-1"

    names = [item.name for item in ran["pod"]]
    assert "PYTHON_GET_URL" in names
    assert "PYTHON_PUT_URL" not in names
    assert {item.name: item.value for item in ran["pod"]}["PYTHON_GET_URL"].startswith(
        "https://s3.example/"
    )
    # The URL is a credential: the log names the file and the version, never the signature.
    assert "X-Amz" not in caplog.text and "s3.example" not in caplog.text
