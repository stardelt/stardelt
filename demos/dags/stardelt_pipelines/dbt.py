"""Run a `dbt` task as a pod of its own (`demos/images/dbt`, the tool image).

A `dbt` task is a `KubernetesPodOperator`, exactly like a `notebook` task: the tool image has no
Airflow, so the worker only orchestrates it and the pod runs one process,
`/usr/local/bin/stardelt-dbt`. That entrypoint mints a fresh engine token from the pipeline's
principal on every invocation and `exec`s dbt with the arguments this module builds — a token
lives five minutes, so it is never taken from the image or from the worker.

The pod holds no storage credential: dbt reads the query engine and nothing else. The principal's
`client-id` and `client-secret` arrive through `secretKeyRef` (nothing secret passes through
Python), and the engine's CA Secret is mounted read-only at `/etc/stardelt/trino-ca`.

The sample project ships in the image at `/opt/dbt/projects/<name>`; a task names one with
`config.project`. A bundle project instead pins the bytes of its archive in the group
(`config.projectVersion` and `config.projectSha256`, stardelt/stardelt#1894 A); the loader
signs one GET of that version and the pod fetches, checks and unpacks it
(`demos/images/dbt/fetch_project.py`, #1894 C).

The pure parts (`project_dir`, `dbt_arguments`, `pod_env`, `archive_key`) import no
Airflow, so the tests that cover them run without the loader image.
"""
from __future__ import annotations

import logging
import os
import re

from kubernetes.client import models as k8s

from stardelt_pipelines import notebook, trino

try:  # Airflow is in the loader image and on the cluster, not in the unit-test environment.
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
except ImportError:  # pragma: no cover - the operator tests importorskip the provider
    KubernetesPodOperator = object  # type: ignore[assignment,misc]

log = logging.getLogger(__name__)
IMAGE_ENV = "PIPELINE_DBT_IMAGE"
TRINO_CA_SECRET_ENV = "PIPELINE_DBT_TRINO_CA_SECRET"
DEFAULT_IMAGE = "ghcr.io/stardelt/dbt:demo"
PROJECTS_DIR = "/opt/dbt/projects"
# Where the pod unpacks a pinned bundle project (`demos/images/dbt/fetch_project.py`, #1894 C).
BUNDLE_PROJECT_DIR = "/tmp/dbt-project"
TRINO_CA_MOUNT = "/etc/stardelt/trino-ca"
TRINO_CA_FILE = f"{TRINO_CA_MOUNT}/ca.crt"
DEFAULT_TRINO_CA_SECRET = "trino-ca"
MAX_BATCHES = 8
MAX_THREADS = 16
# A project is one directory name under PROJECTS_DIR: lower-case letters, digits and dashes.
_PROJECT = re.compile(r"^[a-z][a-z0-9-]{0,38}$")


def project_dir(project: str) -> str:
    """`/opt/dbt/projects/<project>`, or a `ValueError` when the name is not one directory.

    The name becomes a path, so it is checked here rather than normalized: no slash, no `..`,
    no absolute path can name a directory outside `PROJECTS_DIR`.
    """
    if not isinstance(project, str) or not _PROJECT.match(project):
        raise ValueError(
            f"the dbt project `{project}` is not a project name (1 to 39 lower-case letters, "
            "digits and dashes, starting with a letter)"
        )
    return f"{PROJECTS_DIR}/{project}"


def dbt_arguments(
    *, project: str, select: str, threads: str, vars_text: str | None, pinned: bool = False
) -> list[str]:
    """The arguments of one `dbt build`: a project, one selector, its threads, its vars.

    An image project runs from `/opt/dbt/projects/<project>`; a `pinned` bundle project from
    `BUNDLE_PROJECT_DIR`, where the pod unpacks its archive. Both use the project's own
    `profiles.yml`.

    A list of arguments, never a command string: nothing here goes through a shell.
    """
    directory = project_dir(project)
    if pinned:
        directory = BUNDLE_PROJECT_DIR
    arguments = [
        "build",
        "--project-dir",
        directory,
        "--profiles-dir",
        directory,
        "--select",
        select,
        "--threads",
        threads,
    ]
    if vars_text is not None:
        arguments += ["--vars", vars_text]
    return arguments


def archive_key(owner_group: str, project: str) -> str:
    """`<ownerGroup>/<project>.tar.gz`: the pinned archive Nova stores for a bundle project.

    `project_dir` checks the name first, and `notebook.source_key` refuses a group or name that
    could leave the group's prefix.
    """
    project_dir(project)
    return notebook.source_key(owner_group, f"{project}.tar.gz")


def pod_env(*, principal_secret: str, client_tags: tuple[str, ...] = ()) -> list[k8s.V1EnvVar]:
    """The environment of the dbt pod: the wrapper's contract, and no literal credential.

    `stardelt-dbt` requires the engine URL, the token endpoint and the principal's client
    credentials; the CA file is where the operator mounts the CA Secret. The two endpoints come
    from the loader's own environment, the credentials from the principal's Secret through
    `secretKeyRef`. `client_tags` become `DBT_TRINO_CLIENT_TAGS`, comma-joined
    (`trino.lineage_tags` removes commas from each value).
    """
    env = [
        k8s.V1EnvVar(name="PIPELINE_TRINO_URL", value=_required("PIPELINE_TRINO_URL")),
        k8s.V1EnvVar(name="PIPELINE_TOKEN_URL", value=_required("PIPELINE_TOKEN_URL")),
        k8s.V1EnvVar(name="PIPELINE_TRINO_CA_FILE", value=TRINO_CA_FILE),
        _secret_env("PIPELINE_CLIENT_ID", principal_secret, "client-id"),
        _secret_env("PIPELINE_CLIENT_SECRET", principal_secret, "client-secret"),
    ]
    if client_tags:
        # The project's profile sends them as dbt-trino's `client_tags`, so Nova files the run's
        # queries under the pipeline (`pipeline=`, `task=`, `run=`, as a `sql` task's, #66).
        env.append(k8s.V1EnvVar(name="DBT_TRINO_CLIENT_TAGS", value=",".join(client_tags)))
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


def _ca_secret() -> str:
    """The Secret the pod mounts for the CA: the loader's setting, or the platform's default."""
    return (os.environ.get(TRINO_CA_SECRET_ENV) or "").strip() or DEFAULT_TRINO_CA_SECRET


class DbtPodOperator(KubernetesPodOperator):
    """One `dbt` task, run in a pod of the pinned dbt image.

    The image and the CA Secret come from the loader's environment (`PIPELINE_DBT_*`), read at
    execution time, so a DAG still parses on an install that has no dbt image and the task fails
    with a sentence instead of a missing image. The image is pulled on every run, because its
    tag is mutable and a rebuilt image has to reach the next pod.
    """

    def __init__(
        self,
        *,
        pipeline: str,
        owner_group: str,
        project: str,
        select: str,
        threads: str,
        vars_text: str | None,
        project_version: str | None,
        project_sha256: str | None,
        principal_secret: str,
        namespace: str,
        **kwargs,
    ) -> None:
        self.pipeline = pipeline
        self.owner_group = owner_group
        self.project = project
        self.select = select
        self.threads = threads
        self.vars_text = vars_text
        self.project_version = project_version
        self.project_sha256 = project_sha256
        self.principal_secret = principal_secret
        super().__init__(
            namespace=namespace,
            image=None,  # set in execute from PIPELINE_DBT_IMAGE
            # `:demo` is a mutable tag, and the API server would default it to IfNotPresent: a
            # rebuilt image must reach the next pod, or a fix under demos/images/dbt or the shop
            # project stays invisible on a node that ran the old one (#338).
            image_pull_policy="Always",
            cmds=["/usr/local/bin/stardelt-dbt"],
            arguments=dbt_arguments(
                project=project, select=select, threads=threads, vars_text=vars_text, pinned=project_version is not None
            ),
            labels={
                "app.kubernetes.io/name": "pipeline-dbt",
                "stardelt.io/pipeline": pipeline,
                # The owner group's label: its SparkCluster admits it (stardelt-platform#1425).
                f"stardelt.io/group.{owner_group}": "true",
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
            container_resources=k8s.V1ResourceRequirements(
                requests={"cpu": "250m", "memory": "1Gi"},
                limits={"cpu": "1", "memory": "2Gi"},
            ),
            termination_grace_period=30,
            get_logs=True,
            on_finish_action="delete_pod",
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
        """Give the pod its image, its CA Secret and the principal's environment, then run it."""
        self.image = (os.environ.get(IMAGE_ENV) or "").strip() or DEFAULT_IMAGE
        ca_secret = _ca_secret()
        self.volumes = [
            k8s.V1Volume(
                name="trino-ca",
                secret=k8s.V1SecretVolumeSource(
                    secret_name=ca_secret,
                    items=[k8s.V1KeyToPath(key="ca.crt", path="ca.crt")],
                ),
            )
        ]
        self.volume_mounts = [
            k8s.V1VolumeMount(name="trino-ca", mount_path=TRINO_CA_MOUNT, read_only=True)
        ]
        dag_run = context["dag_run"]
        self.env_vars = list(self.env_vars) + pod_env(
            principal_secret=self.principal_secret,
            client_tags=trino.lineage_tags(dag_run.dag_id, self.task_id, dag_run.run_id),
        )
        if self.project_version is not None:
            # A bundle project (#1894 C): one signed GET of the pinned version and the pinned
            # sha256; the pod fetches, checks and unpacks it. The URL is a credential: not logged.
            key = archive_key(self.owner_group, self.project)
            bucket = _required(notebook.BUCKET_ENV)
            s3 = notebook._s3_client(
                os.environ.get(notebook.S3_CONN_ENV, notebook.DEFAULT_S3_CONN)
            )
            get_url, _ = notebook._presigned(s3, bucket, key, self.project_version, None)
            log.info("dbt project archive %s at object version %s", key, self.project_version)
            self.env_vars += [
                k8s.V1EnvVar(name="DBT_PROJECT_URL", value=get_url),
                k8s.V1EnvVar(name="DBT_PROJECT_SHA256", value=self.project_sha256),
            ]
        return super().execute(context)
