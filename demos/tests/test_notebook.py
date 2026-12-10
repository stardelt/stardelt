"""The pure parts of a `notebook` task, plus the operator's pre-signing and env wiring.

The operator tests need Airflow's Kubernetes provider (the loader image and the dev cluster have
it; the plain pytest job does not), so each of them skips when the provider is absent.
"""
import logging
from datetime import datetime, timezone

import pytest
from stardelt_pipelines import notebook
from stardelt_pipelines.notebook import (
    merged_params,
    output_key,
    pod_env,
    source_key,
)

PROVIDER = "airflow.providers.cncf.kubernetes"

RUN_ID = "manual__2026-10-21T03:00:00+00:00"
RUN_AFTER = datetime(2026, 10, 21, 3, 0, tzinfo=timezone.utc)

GET_KEY = "analytics/Report - daily.ipynb"
PUT_KEY = f"_runs/analytics/nbtest/{RUN_ID}/report.ipynb"


class DagRun:
    dag_id = "stardelt__nbtest"
    run_id = RUN_ID
    run_after = RUN_AFTER
    # A `DagRun` built by Airflow carries `conf`, the run's parameters (a dict by default; the
    # database column is nullable). The loader reads `run_values(dag_run.conf, …)`, which a real
    # run always provides.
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
    """A `NotebookPodOperator` with the pod settings the loader would give it."""
    from stardelt_pipelines.notebook import NotebookPodOperator

    kwargs = {
        "task_id": "report",
        "pipeline": "nbtest",
        "owner_group": "analytics",
        "notebook": "Report - daily.ipynb",
        "object_version": "version-1",
        "task_params": {"days": "3"},
        "pipeline_params": {"region": "eu", "days": "1"},
        "principal_secret": "sp-pipeline-analytics",
        "principal_sa": "sp-pipeline-analytics",
        "namespace": "stardelt",
    }
    kwargs.update(overrides)
    return NotebookPodOperator(**kwargs)


def set_contract(monkeypatch):
    monkeypatch.setenv("PIPELINE_NOTEBOOK_IMAGE", "ghcr.io/stardelt/jupyter-singleuser@sha256:aaa")
    monkeypatch.setenv("PIPELINE_NOTEBOOK_BUCKET", "notebooks")
    monkeypatch.setenv("PIPELINE_NOTEBOOK_TRINO_CA_SECRET", "trino-ca")
    monkeypatch.setenv("PIPELINE_TRINO_URL", "https://trino:8443")
    monkeypatch.setenv("PIPELINE_TOKEN_URL", "https://id.example/realms/stardelt/token")


# --- keys ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "owner_group, name",
    [
        ("analytics", "../sales/report.ipynb"),
        ("analytics", "sales/report.ipynb"),
        ("analytics", "sales\\report.ipynb"),
        ("analytics", ".hidden.ipynb"),
        ("analytics", "report\x00.ipynb"),
        ("..", "report.ipynb"),
        ("a/b", "report.ipynb"),
        ("a\\b", "report.ipynb"),
        (".analytics", "report.ipynb"),
        ("analytics", ""),
    ],
)
def test_source_key_refuses_traversal(owner_group, name):
    with pytest.raises(ValueError):
        source_key(owner_group, name)


def test_output_key_is_per_run_and_safe():
    key = output_key("analytics", "nbtest", RUN_ID, "report")
    assert key == PUT_KEY
    # Every run writes under its own prefix, and the key stays one path segment per part.
    assert output_key("analytics", "nbtest", "manual__2026-10-21 04:00:00#2", "report") == (
        "_runs/analytics/nbtest/manual__2026-10-21_04:00:00_2/report.ipynb"
    )
    assert "sales" not in output_key("analytics", "nbtest", RUN_ID, "report")


# --- parameters ---------------------------------------------------------------------------------


def test_merged_params_task_wins():
    merged = merged_params({"days": "1", "region": "eu"}, {"days": "3"})
    assert merged == {"days": "3", "region": "eu"}


# --- the pod's environment ----------------------------------------------------------------------


def test_pod_env_has_no_s3_names_and_no_secret_values(monkeypatch):
    set_contract(monkeypatch)
    canary = "canary-client-secret-value"
    monkeypatch.setenv("PIPELINE_CLIENT_SECRET", canary)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIA-CANARY")

    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={"days": "3"},
        principal_secret="sp-pipeline-analytics",
    )
    names = [item.name for item in env]
    # The notebook pod must not be able to reach the object store: no storage variable at all.
    assert [name for name in names if "S3" in name.upper() or "AWS" in name.upper()] == []
    assert "PIPELINE_NOTEBOOK_S3_CONN" not in names

    by_name = {item.name: item for item in env}
    assert by_name["NOTEBOOK_RUN_DATE"].value == "2026-10-21"
    assert by_name["NOTEBOOK_RUN_ID"].value == RUN_ID
    assert by_name["NOTEBOOK_PARAMS"].value == '{"days": "3"}'
    assert by_name["TRINO_URL"].value == "https://trino:8443"
    assert by_name["REQUESTS_CA_BUNDLE"].value == "/etc/stardelt/trino-ca/ca.crt"
    assert by_name["STARDELT_QUERY_IDS"].value == "/tmp/stardelt-query-ids"

    # The credentials are references: the kubelet reads the Secret, Python never holds a value.
    for name in ("PIPELINE_CLIENT_ID", "PIPELINE_CLIENT_SECRET"):
        assert by_name[name].value is None
        assert by_name[name].value_from.secret_key_ref.name == "sp-pipeline-analytics"
    values = [item.value for item in env if item.value]
    assert canary not in values and "AKIA-CANARY" not in values


def test_the_catalog_token_is_the_projected_file(monkeypatch):
    set_contract(monkeypatch)
    env = pod_env(run_date="2026-10-21", run_id=RUN_ID, params={}, principal_secret="sp-pipeline-analytics")
    by_name = {item.name: item for item in env}
    assert by_name["STARDELT_CATALOG_TOKEN_FILE"].value == "/var/run/secrets/stardelt-catalog/token"
    # The Secret is still the engine's: Trino refuses the workload token (#1271 Q3).
    assert by_name["PIPELINE_CLIENT_SECRET"].value_from.secret_key_ref.name == "sp-pipeline-analytics"


def test_the_kernel_timeout_of_the_loader_reaches_the_pod(monkeypatch):
    set_contract(monkeypatch)
    monkeypatch.setenv("PIPELINE_NOTEBOOK_KERNEL_TIMEOUT", " 300 ")
    env = pod_env(run_date="2026-10-21", run_id=RUN_ID, params={}, principal_secret="sp-pipeline-analytics")
    by_name = {item.name: item for item in env}
    assert by_name["NOTEBOOK_KERNEL_TIMEOUT"].value == "300"


def test_no_kernel_timeout_variable_adds_nothing_to_the_pod(monkeypatch):
    set_contract(monkeypatch)
    monkeypatch.delenv("PIPELINE_NOTEBOOK_KERNEL_TIMEOUT", raising=False)
    env = pod_env(run_date="2026-10-21", run_id=RUN_ID, params={}, principal_secret="sp-pipeline-analytics")
    assert "NOTEBOOK_KERNEL_TIMEOUT" not in [item.name for item in env]
    monkeypatch.setenv("PIPELINE_NOTEBOOK_KERNEL_TIMEOUT", "  ")
    env = pod_env(run_date="2026-10-21", run_id=RUN_ID, params={}, principal_secret="sp-pipeline-analytics")
    assert "NOTEBOOK_KERNEL_TIMEOUT" not in [item.name for item in env]


def test_pod_env_carries_the_wap_branch_only_when_asked(monkeypatch):
    set_contract(monkeypatch)
    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-pipeline-analytics",
        wap_branch=None,
    )
    assert [item.name for item in env if item.name == "STARDELT_WAP_BRANCH"] == []

    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-pipeline-analytics",
        wap_branch="audit_ab",
    )
    branches = [item for item in env if item.name == "STARDELT_WAP_BRANCH"]
    assert len(branches) == 1
    assert branches[0].value == "audit_ab"


def test_pod_env_carries_the_client_tags_only_when_given(monkeypatch):
    set_contract(monkeypatch)
    env = pod_env(run_date="2026-10-21", run_id=RUN_ID, params={}, principal_secret="sp-pipeline-analytics")
    assert "STARDELT_CLIENT_TAGS" not in [item.name for item in env]
    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-pipeline-analytics",
        client_tags=("pipeline=stardelt/nbtest", "task=report", f"run={RUN_ID}"),
    )
    by_name = {item.name: item.value for item in env}
    assert by_name["STARDELT_CLIENT_TAGS"] == f"pipeline=stardelt/nbtest,task=report,run={RUN_ID}"


# --- the operator -------------------------------------------------------------------------------


def test_presign_called_with_version_and_expiry(monkeypatch):
    pytest.importorskip(PROVIDER)
    set_contract(monkeypatch)
    s3 = FakeS3()
    monkeypatch.setattr(notebook, "_s3_client", fake_client(s3))
    monkeypatch.setattr(notebook.KubernetesPodOperator, "execute", lambda self, context: None)

    operator().execute(context())

    assert s3.calls == [
        ("get_object", {"Bucket": "notebooks", "Key": GET_KEY, "VersionId": "version-1"}, 7200),
        ("put_object", {"Bucket": "notebooks", "Key": PUT_KEY}, 7200),
    ]


def test_execute_adds_both_urls_and_never_logs_them(monkeypatch, caplog):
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

    names = [item.name for item in ran["pod"]]
    assert "NOTEBOOK_GET_URL" in names and "NOTEBOOK_PUT_URL" in names
    assert {item.name: item.value for item in ran["pod"]}["NOTEBOOK_GET_URL"].startswith(
        "https://s3.example/"
    )
    tags = {item.name: item.value for item in ran["pod"]}["STARDELT_CLIENT_TAGS"]
    assert tags == f"pipeline=stardelt/nbtest,task=report,run={RUN_ID}"
    # A pre-signed URL is a credential; neither it nor its signature may reach the log.
    assert "X-Amz" not in caplog.text
    assert "s3.example" not in caplog.text
    # What the log is for: the version and the output key.
    assert PUT_KEY in caplog.text
    assert "version-1" in caplog.text


def test_missing_image_env_fails_clearly(monkeypatch):
    pytest.importorskip(PROVIDER)
    monkeypatch.delenv("PIPELINE_NOTEBOOK_IMAGE", raising=False)
    with pytest.raises(ValueError, match="^PIPELINE_NOTEBOOK_IMAGE is not set$"):
        operator().execute(context())


def test_the_pod_carries_the_connections_values(monkeypatch):
    set_contract(monkeypatch)
    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-p",
        connection_name="crm-db",
        connection_keys=("user", "password"),
    )
    by_name = {item.name: item for item in env}
    # The values are references to the synced Secret; the pod names them CONN_<NAME>_<KEY>.
    for name, key in (("CONN_CRM_DB_USER", "user"), ("CONN_CRM_DB_PASSWORD", "password")):
        assert by_name[name].value is None
        assert by_name[name].value_from.secret_key_ref.name == "conn-crm-db"
        assert by_name[name].value_from.secret_key_ref.key == key
    # A connection adds to the environment the pod already had; it replaces nothing.
    assert by_name["PIPELINE_CLIENT_ID"].value_from.secret_key_ref.name == "sp-p"


def test_the_pod_carries_the_connections_type_and_settings(monkeypatch):
    set_contract(monkeypatch)
    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-p",
        connection_name="crm-db",
        connection_type="postgresql",
        connection_config=(("host", "db"),),
    )
    by_name = {item.name: item for item in env}
    # The metadata is not secret: the notebook reads it in the pod, where no store is reachable.
    assert by_name["STARDELT_CONNECTION_CRM_DB_TYPE"].value == "postgresql"
    assert by_name["STARDELT_CONNECTION_CRM_DB_SETTINGS"].value == '{"host": "db"}'

    # Without it, neither variable is added.
    env = pod_env(
        run_date="2026-10-21",
        run_id=RUN_ID,
        params={},
        principal_secret="sp-p",
        connection_name="crm-db",
    )
    names = [item.name for item in env]
    assert "STARDELT_CONNECTION_CRM_DB_TYPE" not in names
    assert "STARDELT_CONNECTION_CRM_DB_SETTINGS" not in names


def test_the_pod_carries_the_owner_groups_label():
    """A group's `SparkCluster` admits pods labelled for that group (stardelt-platform#1425)."""
    pytest.importorskip(PROVIDER)
    labels = operator(owner_group="shop").labels
    assert labels["stardelt.io/group.shop"] == "true"
    # The labels the pod already carried are still there, unchanged.
    assert labels["app.kubernetes.io/name"] == "pipeline-notebook"
    assert labels["stardelt.io/pipeline"] == "nbtest"
    assert len(labels) == 3


def test_the_pod_runs_as_the_principal_with_the_projected_token(monkeypatch):
    pytest.importorskip(PROVIDER)
    set_contract(monkeypatch)
    monkeypatch.setattr(notebook, "_s3_client", fake_client(FakeS3()))
    # The pod is not created here: the sibling test's seam (the cluster API is not this test's).
    monkeypatch.setattr(notebook.KubernetesPodOperator, "execute", lambda self, context: None)
    op = operator()
    op.execute(context())
    assert op.service_account_name == "sp-pipeline-analytics"
    assert [v.name for v in op.volumes] == ["trino-ca", "catalog-token"]
    mount = {m.name: m.mount_path for m in op.volume_mounts}
    assert mount["catalog-token"] == "/var/run/secrets/stardelt-catalog"
    projection = op.volumes[1].projected.sources[0].service_account_token
    assert projection.audience == "stardelt-catalog-workload"
    assert projection.expiration_seconds == 3600
    assert projection.path == "token"


def test_an_invalid_owner_group_never_becomes_a_label():
    pytest.importorskip(PROVIDER)
    with pytest.raises(ValueError, match="owner group"):
        operator(owner_group="shop/other")
