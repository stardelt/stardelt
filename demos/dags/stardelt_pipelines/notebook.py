"""Run a `notebook` task as a pod of its own (scheduled jobs, phase J2).

The notebook image has no Airflow, so an image override of the Airflow task pod can never work
(`airflow tasks run` exits 127 there — the first attempt of this ticket proved it). A `notebook`
task is therefore a `KubernetesPodOperator`: its pod runs one process,
`python3 -m stardelt.notebook_run`, from the pinned notebook image (platform#315), and the
operator only orchestrates — it runs in the ordinary worker pod.

The notebook pod holds no storage credential. The worker, which has the object-store connection,
pre-signs one GET of the published object version and one PUT of the executed copy and hands the
pod only those two URLs (`NOTEBOOK_GET_URL`, `NOTEBOOK_PUT_URL`); the principal's client
credentials arrive through a `secretKeyRef`, exactly like the `sql` tasks' pod override.

The pure parts (`source_key`, `output_key`, `merged_params`, `pod_env`) import no Airflow, so the
tests that cover them run without the loader image.
"""
from __future__ import annotations

import json
import logging
import os
import string
from collections.abc import Mapping

from kubernetes.client import models as k8s

from stardelt_pipelines import trino, wap
from stardelt_pipelines.expand import run_values

try:  # Airflow is in the loader image and on the cluster, not in the unit-test environment.
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
except ImportError:  # pragma: no cover - the operator tests importorskip the provider
    KubernetesPodOperator = object  # type: ignore[assignment,misc]

log = logging.getLogger(__name__)

TRINO_CA_MOUNT = "/etc/stardelt/trino-ca"
TRINO_CA_FILE = f"{TRINO_CA_MOUNT}/ca.crt"
# The projected ServiceAccount token the kubelet writes for the catalog audience (#492). A
# notebook task pod reads it as its catalog credential; the engine keeps the client secret.
CATALOG_TOKEN_DIR = "/var/run/secrets/stardelt-catalog"
CATALOG_TOKEN_AUDIENCE = "stardelt-catalog-workload"
QUERY_IDS_FILE = "/tmp/stardelt-query-ids"
SIGNED_URL_TTL_SECONDS = 7200
DEFAULT_S3_CONN = "stardelt_s3"
IMAGE_ENV = "PIPELINE_NOTEBOOK_IMAGE"
BUCKET_ENV = "PIPELINE_NOTEBOOK_BUCKET"
S3_CONN_ENV = "PIPELINE_NOTEBOOK_S3_CONN"
TRINO_CA_SECRET_ENV = "PIPELINE_NOTEBOOK_TRINO_CA_SECRET"
KERNEL_TIMEOUT_ENV = "PIPELINE_NOTEBOOK_KERNEL_TIMEOUT"
# What a run id may keep: everything else becomes `_`, so a key stays one path segment.
_RUN_ID_CHARS = frozenset(string.ascii_letters + string.digits + "_.:+-")


def source_key(owner_group: str, notebook: str) -> str:
    """`<ownerGroup>/<notebook>`: the published notebook a group's pipeline runs.

    Both parts are one path segment. A name that could climb out of the group's prefix (`..`, a
    slash, a backslash, a leading dot or a NUL) is refused here rather than normalized: the key
    is built from the pipeline's own `ownerGroup`, so no task can read another group's notebook.
    """
    return f"{_segment(owner_group, 'owner group')}/{_segment(notebook, 'notebook name')}"


def _segment(value: str, what: str) -> str:
    """`value` as one S3 key segment, or a `ValueError` that names the rule it breaks."""
    if not isinstance(value, str) or not value:
        raise ValueError(f"the {what} is empty")
    for bad, rule in (
        ("\x00", "contains a NUL byte"),
        ("..", "contains `..`"),
        ("/", "contains a slash"),
        ("\\", "contains a backslash"),
    ):
        if bad in value:
            raise ValueError(f"the {what} {rule}")
    if value.startswith("."):
        raise ValueError(f"the {what} starts with a dot")
    return value


def output_key(owner_group: str, pipeline: str, run_id: str, task: str) -> str:
    """`_runs/<ownerGroup>/<pipeline>/<run_id>/<task>.ipynb`: this run's executed copy.

    A group name starts with a letter or a digit, so `_runs` is never a group's prefix. Airflow run
    ids carry characters an object key should not (`+`, `:`), so everything outside
    `[A-Za-z0-9_.:+-]` becomes `_`.
    """
    safe_run_id = "".join(char if char in _RUN_ID_CHARS else "_" for char in run_id)
    return f"_runs/{_segment(owner_group, 'owner group')}/{pipeline}/{safe_run_id}/{task}.ipynb"


def merged_params(
    pipeline_params: Mapping[str, str], task_params: Mapping[str, str]
) -> dict[str, str]:
    """The pipeline's parameters with the task's on top (a task's value wins)."""
    merged = dict(pipeline_params)
    merged.update(task_params)
    return merged


def pod_env(
    *,
    prefix: str = "NOTEBOOK",
    run_date: str,
    run_id: str,
    params: Mapping[str, str],
    principal_secret: str,
    connection_name: str | None = None,
    connection_keys: tuple[str, ...] = (),
    connection_type: str | None = None,
    connection_config: tuple[tuple[str, str], ...] = (),
    wap_branch: str | None = None,
    client_tags: tuple[str, ...] = (),
) -> list[k8s.V1EnvVar]:
    """The environment of the notebook pod: the wrapper's contract, and no storage credential.

    `prefix` is the wrapper's variable prefix: `NOTEBOOK` for `stardelt.notebook_run`, `PYTHON`
    for `stardelt.python_run`, which reads the same three names.

    `NOTEBOOK_PARAMS` is the merged parameter object (sorted, so the pod spec is stable);
    the principal's `client-id` and `client-secret` come from its Secret through `secretKeyRef`
    (nothing secret passes through Python). The engine and identity endpoints come from the
    loader's own environment. When the loader's environment sets `PIPELINE_NOTEBOOK_KERNEL_TIMEOUT`
    (seconds), the pod gets it as `NOTEBOOK_KERNEL_TIMEOUT`, how long papermill waits for the kernel
    on a busy node (the wrapper checks the range and defaults to 180); unset, the pod gets nothing.

    A named `Connection`'s values arrive as `CONN_<NAME>_<KEY>` `secretKeyRef`s to Secret
    `conn-<name>`; nothing passes through Python. Its type and settings arrive as
    `STARDELT_CONNECTION_<NAME>_TYPE` and `..._SETTINGS`, so `stardelt.connection()` reads them in
    the pod, where the platform's secret store is not reachable.

    The Secret is the engine's credential (Trino refuses the workload token, #1271 Q3/Q4); the
    catalog's is the kubelet's projected token at `STARDELT_CATALOG_TOKEN_FILE` (#492).

    `client_tags` become `STARDELT_CLIENT_TAGS`, comma-joined: the library sends them with every Trino query of the pod, so Nova files the query under the pipeline run (`pipeline=`, `task=`, `run=`, the tags a `sql` task sends).
    """
    env = [
        k8s.V1EnvVar(name=f"{prefix}_PARAMS", value=json.dumps(dict(params), sort_keys=True)),
        k8s.V1EnvVar(name=f"{prefix}_RUN_DATE", value=run_date),
        k8s.V1EnvVar(name=f"{prefix}_RUN_ID", value=run_id),
        k8s.V1EnvVar(name="TRINO_URL", value=_required("PIPELINE_TRINO_URL")),
        k8s.V1EnvVar(name="REQUESTS_CA_BUNDLE", value=TRINO_CA_FILE),
        k8s.V1EnvVar(name="PIPELINE_TOKEN_URL", value=_required("PIPELINE_TOKEN_URL")),
        _secret_env("PIPELINE_CLIENT_ID", principal_secret, "client-id"),
        _secret_env("PIPELINE_CLIENT_SECRET", principal_secret, "client-secret"),
        k8s.V1EnvVar(name="STARDELT_QUERY_IDS", value=QUERY_IDS_FILE),
        k8s.V1EnvVar(name="STARDELT_CATALOG_TOKEN_FILE", value=f"{CATALOG_TOKEN_DIR}/token"),
    ]
    if connection_name is not None:
        # `crm-db` -> `CONN_CRM_DB_<KEY>`: the platform's promise for a connection's secret keys.
        suffix = connection_name.upper().replace("-", "_")
        prefix = f"CONN_{suffix}_"
        for key in connection_keys:
            env.append(_secret_env(f"{prefix}{key.upper()}", f"conn-{connection_name}", key))
        meta_prefix = f"STARDELT_CONNECTION_{suffix}_"
        if connection_type:
            env.append(k8s.V1EnvVar(name=f"{meta_prefix}TYPE", value=connection_type))
        if connection_config:
            env.append(
                k8s.V1EnvVar(
                    name=f"{meta_prefix}SETTINGS",
                    value=json.dumps(dict(connection_config), sort_keys=True),
                )
            )
    kernel_timeout = (os.environ.get(KERNEL_TIMEOUT_ENV) or "").strip()
    if kernel_timeout:
        env.append(k8s.V1EnvVar(name="NOTEBOOK_KERNEL_TIMEOUT", value=kernel_timeout))
    if wap_branch is not None:
        # The library sets `spark.wap.branch` from this: the task's Spark write targets the
        # run's audit branch instead of `main` (#828, #820 Q1f).
        env.append(k8s.V1EnvVar(name="STARDELT_WAP_BRANCH", value=wap_branch))
    if client_tags:
        # Trino splits client tags on commas; `trino.lineage_tags` already removed them from
        # every value, so a comma here only ever separates two tags.
        env.append(k8s.V1EnvVar(name="STARDELT_CLIENT_TAGS", value=",".join(client_tags)))
    return env


def _secret_env(name: str, secret: str, key: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(
        name=name,
        value_from=k8s.V1EnvVarSource(
            secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)
        ),
    )


def _required(name: str) -> str:
    """A non-empty variable from the loader's environment, or a one-line error naming it."""
    value = (os.environ.get(name) or "").strip()
    if not value:
        raise ValueError(f"{name} is not set")
    return value


def _s3_client(conn_id: str):
    """The worker's S3 client: the only component here that holds the object-store credentials.

    A client whose pre-signed URLs use SigV4, not the hook's default client: with this connection
    (`us-east-1`, custom endpoint) the default signs with the legacy SigV2 scheme, and the object
    store rejects a SigV2 **PUT** with `403` — a GET happens to work, so only the upload of the
    executed notebook failed. The connection's own config (path-style) is kept.
    """
    from botocore.config import Config
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = S3Hook(aws_conn_id=conn_id)
    return hook.get_client_type(config=hook.config.merge(Config(signature_version="s3v4")))


def _presigned(
    s3, bucket: str, get_key: str, version: str, put_key: str | None
) -> tuple[str, str | None]:
    """One GET of the pinned version and one PUT of the output key, both short-lived.

    Without a `put_key` (a `python` task uploads nothing) only the GET is signed, and the second
    URL is `None`. The URLs are credentials; the caller hands them to the pod and never logs them.
    """
    get_url = s3.generate_presigned_url(
        "get_object",
        Params={"Bucket": bucket, "Key": get_key, "VersionId": version},
        ExpiresIn=SIGNED_URL_TTL_SECONDS,
    )
    if put_key is None:
        return get_url, None
    put_url = s3.generate_presigned_url(
        "put_object",
        Params={"Bucket": bucket, "Key": put_key},
        ExpiresIn=SIGNED_URL_TTL_SECONDS,
    )
    return get_url, put_url


class NotebookPodOperator(KubernetesPodOperator):
    """One `notebook` task, run in a pod of the pinned notebook image.

    The pod is built at execution time because the image, the bucket and the CA Secret come from
    the loader's environment (`PIPELINE_NOTEBOOK_*`), so a DAG still parses on an install that has
    no notebook stack — and the task fails with a sentence instead of a missing image.
    """

    KIND = "notebook"
    COMMAND_MODULE = "stardelt.notebook_run"
    ENV_PREFIX = "NOTEBOOK"

    def __init__(
        self,
        *,
        pipeline: str,
        owner_group: str,
        notebook: str,
        object_version: str,
        task_params: Mapping[str, str],
        pipeline_params: Mapping[str, str],
        principal_secret: str,
        principal_sa: str,
        namespace: str,
        connection_name: str | None = None,
        connection_keys: tuple[str, ...] = (),
        connection_type: str | None = None,
        connection_config: tuple[tuple[str, str], ...] = (),
        wap: bool = False,
        executed_copy: bool = True,
        **kwargs,
    ) -> None:
        self.pipeline = pipeline
        self.owner_group = owner_group
        self.notebook = notebook
        self.object_version = object_version
        self.task_params = dict(task_params)
        self.pipeline_params = dict(pipeline_params)
        self.principal_secret = principal_secret
        self.principal_sa = principal_sa
        self.connection_name = connection_name
        self.connection_keys = tuple(connection_keys)
        self.connection_type = connection_type
        self.connection_config = tuple(connection_config)
        self.wap = wap
        self.executed_copy = executed_copy
        super().__init__(
            namespace=namespace,
            image=None,  # set in execute from PIPELINE_NOTEBOOK_IMAGE
            cmds=["python3", "-m", self.COMMAND_MODULE],
            labels={
                "app.kubernetes.io/name": f"pipeline-{self.KIND}",
                "stardelt.io/pipeline": pipeline,
                # The owner group's label: its SparkCluster admits it (stardelt-platform#1425).
                f"stardelt.io/group.{_segment(owner_group, 'owner group')}": "true",
            },
            security_context=k8s.V1PodSecurityContext(
                run_as_non_root=True,
                run_as_user=1000,
                run_as_group=100,
                fs_group=100,
                seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
            ),
            container_security_context=k8s.V1SecurityContext(
                allow_privilege_escalation=False,
                capabilities=k8s.V1Capabilities(drop=["ALL"]),
            ),
            automount_service_account_token=False,
            service_account_name=principal_sa,
            container_resources=k8s.V1ResourceRequirements(
                requests={"cpu": "250m", "memory": "512Mi"},
                limits={"cpu": "2", "memory": "2Gi"},
            ),
            termination_grace_period=30,
            get_logs=True,
            on_finish_action="delete_pod",
            # The pod spec carries the two pre-signed URLs; a failure must not dump it into the
            # task log (they are credentials, and the log outlives the run).
            log_pod_spec_on_failure=False,
            startup_timeout_seconds=300,
            reattach_on_restart=False,
            in_cluster=True,
            random_name_suffix=True,
            do_xcom_push=False,
            **kwargs,
        )

    def build_pod_request_obj(self, context=None, **kwargs):
        """The operator's pod, with service links off (platform#315: they leak every Service)."""
        pod = super().build_pod_request_obj(context, **kwargs)
        pod.spec.enable_service_links = False
        return pod

    def execute(self, context):
        """Hand the pod its pre-signed URL(s) and the principal's environment, then run it."""
        self.image = _required(IMAGE_ENV)
        bucket = _required(BUCKET_ENV)
        ca_secret = _required(TRINO_CA_SECRET_ENV)
        self.volumes = [
            k8s.V1Volume(
                name="trino-ca",
                secret=k8s.V1SecretVolumeSource(
                    secret_name=ca_secret,
                    items=[k8s.V1KeyToPath(key="ca.crt", path="ca.crt")],
                ),
            ),
            k8s.V1Volume(
                name="catalog-token",
                projected=k8s.V1ProjectedVolumeSource(
                    sources=[
                        k8s.V1VolumeProjection(
                            service_account_token=k8s.V1ServiceAccountTokenProjection(
                                audience=CATALOG_TOKEN_AUDIENCE,
                                expiration_seconds=3600,
                                path="token",
                            )
                        )
                    ]
                ),
            ),
        ]
        self.volume_mounts = [
            k8s.V1VolumeMount(name="trino-ca", mount_path=TRINO_CA_MOUNT, read_only=True),
            k8s.V1VolumeMount(
                name="catalog-token", mount_path=CATALOG_TOKEN_DIR, read_only=True
            ),
        ]

        dag_run = context["dag_run"]
        fallback = (context.get("logical_date") or dag_run.run_after).date().isoformat()
        run_date, overrides = run_values(dag_run.conf, fallback)
        run_id = dag_run.run_id
        wap_branch = wap.branch_name(dag_run.dag_id, run_id) if self.wap else None
        get_key = source_key(self.owner_group, self.notebook)
        put_key = (
            output_key(self.owner_group, self.pipeline, run_id, self.task_id)
            if self.executed_copy
            else None
        )

        s3 = _s3_client(os.environ.get(S3_CONN_ENV, DEFAULT_S3_CONN))
        get_url, put_url = _presigned(s3, bucket, get_key, self.object_version, put_key)
        # The output key and the version are not credentials; the URLs are, and never appear here.
        if put_key is None:
            log.info(
                "the task's file `%s` at object version %s",
                self.notebook,
                self.object_version,
            )
        else:
            log.info(
                "notebook `%s` at object version %s; this run writes %s",
                self.notebook,
                self.object_version,
                put_key,
            )

        self.env_vars = list(self.env_vars) + pod_env(
            prefix=self.ENV_PREFIX,
            run_date=run_date,
            run_id=run_id,
            params=merged_params(merged_params(self.pipeline_params, self.task_params), overrides),
            principal_secret=self.principal_secret,
            connection_name=self.connection_name,
            connection_keys=self.connection_keys,
            connection_type=self.connection_type,
            connection_config=self.connection_config,
            wap_branch=wap_branch,
            client_tags=trino.lineage_tags(dag_run.dag_id, self.task_id, run_id),
        )
        self.env_vars += [
            k8s.V1EnvVar(name=f"{self.ENV_PREFIX}_GET_URL", value=get_url),
        ]
        if put_url is not None:
            self.env_vars += [
                k8s.V1EnvVar(name=f"{self.ENV_PREFIX}_PUT_URL", value=put_url),
            ]
        return super().execute(context)
