"""Run a `delta-snapshot` task as a pod of its own (`demos/images/delta-snapshot`, the tool image).

The tool image has no Airflow, so the worker only orchestrates it and the pod runs one process,
`/usr/local/bin/stardelt-delta-snapshot`. The container's runner reads the kubelet's projected
catalog token from its read-only file into `CATALOG_TOKEN` (never logged, never in the pod spec)
and `exec`s the tool with the arguments as a list — nothing here goes through a shell.

The pod runs as the principal's ServiceAccount (`sp-<name>`), holds no storage credential in the
pod spec (the S3 keys arrive through `secretKeyRef` to `stardelt-s3-creds`), and keeps the
default API token out (`automount_service_account_token=False`).

The pure parts (`snapshot_arguments`, `pod_env`, `RUNNER`) import no Airflow, so the tests that
cover them run without the loader image.
"""
from __future__ import annotations

import os

from kubernetes.client import models as k8s

from stardelt_pipelines.catalog_properties import catalog_rest_root

try:  # Airflow is in the loader image and on the cluster, not in the unit-test environment.
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
except ImportError:  # pragma: no cover - the operator tests importorskip the provider
    KubernetesPodOperator = object  # type: ignore[assignment,misc]

IMAGE_ENV = "PIPELINE_DELTA_SNAPSHOT_IMAGE"
DEFAULT_IMAGE = "ghcr.io/stardelt/delta-snapshot:demo"
CATALOG_URI_ENV = "PIPELINE_CATALOG_URL"
DEFAULT_CATALOG_URI = "http://lakekeeper.stardelt.svc.cluster.local:8181"
S3_SECRET = "stardelt-s3-creds"
CATALOG_TOKEN_DIR = "/var/run/secrets/stardelt-catalog"
CATALOG_TOKEN_AUDIENCE = "stardelt-catalog-workload"

# The pod's runner: read the projected ServiceAccount token into CATALOG_TOKEN without echoing
# it, then exec the tool with every argument literal (`"$@"`, never `eval`).
RUNNER = """\
set -euo pipefail
CATALOG_TOKEN="$(cat /var/run/secrets/stardelt-catalog/token)"
export CATALOG_TOKEN
exec "$@"
"""


def snapshot_arguments(source: str, target: str, target_location: str) -> list[str]:
    """The tool's arguments for one snapshot: a list, never a shell string."""
    return [
        "/usr/local/bin/stardelt-delta-snapshot",
        "--source",
        source,
        "--target",
        target,
        "--target-location",
        target_location,
    ]


def _secret_env(name: str, secret: str, key: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(
        name=name,
        value_from=k8s.V1EnvVarSource(
            secret_key_ref=k8s.V1SecretKeySelector(name=secret, key=key)
        ),
    )


def pod_env(*, catalog_uri: str, target: str) -> list[k8s.V1EnvVar]:
    """The environment of the delta-snapshot pod: its contract, and no literal credential.

    The catalog URI is normalised to the Iceberg REST root, the warehouse is the target's catalog
    name, and the S3 values are `secretKeyRef`s to `stardelt-s3-creds`. `CATALOG_TOKEN` is not
    here: the runner reads it from the projected token file.
    """
    return [
        k8s.V1EnvVar(name="CATALOG_URI", value=catalog_rest_root(catalog_uri)),
        k8s.V1EnvVar(name="WAREHOUSE", value=target.split(".")[0]),
        _secret_env("S3_ENDPOINT", S3_SECRET, "endpoint"),
        _secret_env("S3_REGION", S3_SECRET, "region"),
        _secret_env("S3_ACCESS_KEY", S3_SECRET, "access-key"),
        _secret_env("S3_SECRET_KEY", S3_SECRET, "secret-key"),
        k8s.V1EnvVar(name="HOME", value="/tmp"),
        k8s.V1EnvVar(name="PYTHONUNBUFFERED", value="1"),
    ]


class DeltaSnapshotPodOperator(KubernetesPodOperator):
    """One `delta-snapshot` task, run in a pod of the pinned tool image.

    The image comes from the loader's environment (`PIPELINE_DELTA_SNAPSHOT_IMAGE`), read at
    execution time, so a DAG still parses on an install without the tool image and the task fails
    with a sentence instead of a missing image. The image is pulled on every run, because its
    tag is mutable and a rebuilt image has to reach the next pod.
    """

    def __init__(
        self,
        *,
        pipeline: str,
        owner_group: str,
        source: str,
        target: str,
        target_location: str,
        principal_sa: str,
        namespace: str,
        **kwargs,
    ) -> None:
        self.pipeline = pipeline
        self.owner_group = owner_group
        self.source = source
        self.target = target
        self.target_location = target_location
        self.principal_sa = principal_sa
        super().__init__(
            namespace=namespace,
            image=None,  # set in execute from PIPELINE_DELTA_SNAPSHOT_IMAGE
            image_pull_policy="Always",
            cmds=["/bin/bash", "-c", RUNNER],
            arguments=snapshot_arguments(source, target, target_location),
            labels={
                "app.kubernetes.io/name": "pipeline-delta-snapshot",
                "stardelt.io/pipeline": pipeline,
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
            service_account_name=principal_sa,
            automount_service_account_token=False,
            container_resources=k8s.V1ResourceRequirements(
                requests={"cpu": "500m", "memory": "1Gi"},
                limits={"cpu": "2", "memory": "3Gi"},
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
        """Give the pod its image, its projected token, its tmp volume and its environment."""
        self.image = (os.environ.get(IMAGE_ENV) or "").strip() or DEFAULT_IMAGE
        self.volumes = [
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
            k8s.V1Volume(name="tmp", empty_dir=k8s.V1EmptyDirVolumeSource()),
        ]
        self.volume_mounts = [
            k8s.V1VolumeMount(
                name="catalog-token", mount_path=CATALOG_TOKEN_DIR, read_only=True
            ),
            k8s.V1VolumeMount(name="tmp", mount_path="/tmp"),
        ]
        self.env_vars = list(self.env_vars) + pod_env(
            catalog_uri=os.environ.get(CATALOG_URI_ENV) or DEFAULT_CATALOG_URI,
            target=self.target,
        )
        return super().execute(context)
