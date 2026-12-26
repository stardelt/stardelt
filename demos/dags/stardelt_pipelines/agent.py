"""Run an `agent` task as a pod of its own (`ghcr.io/stardelt/agent`, the agent image).

An `agent` task is a `KubernetesPodOperator`, like `dbt` and the delta tools: the agent image has
no Airflow, so the worker only orchestrates it and the pod runs one process, `stardelt agent run`.
The CLI mints a token from the pipeline's principal (`PIPELINE_TOKEN_URL` and the
`PIPELINE_CLIENT_ID`/`PIPELINE_CLIENT_SECRET` `secretKeyRef`s), posts the goal to Nova's
`POST /api/ask/jobs` and, with `--wait`, follows `GET /api/ask/runs/{id}/events` until the run
answers. Writes proposed by the run stay pending in Nova's Approvals queue (propose-only v1).

The pure parts (`agent_arguments`, `pod_env`) import no Airflow, so the tests that cover them run
without the loader image.
"""
from __future__ import annotations

import os

from kubernetes.client import models as k8s

try:  # Airflow is in the loader image and on the cluster, not in the unit-test environment.
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
except ImportError:  # pragma: no cover - the operator tests importorskip the provider
    KubernetesPodOperator = object  # type: ignore[assignment,misc]

IMAGE_ENV = "PIPELINE_AGENT_IMAGE"
DEFAULT_IMAGE = "ghcr.io/stardelt/agent:dev"
NOVA_API_URL_ENV = "STARDELT_NOVA_API_URL"
DEFAULT_NOVA_API_URL = "http://nova.stardelt.svc.cluster.local:8080"


def agent_arguments(goal: str, *, endpoint: str | None = None, wait: bool = True) -> list[str]:
    """The arguments of one `stardelt agent run`: one argv list, never a shell string.

    The CLI's argparse layout puts `--endpoint` on the parent `agent` parser, before `run`, and
    `--wait` on the `run` subparser, after the goal (`python/stardelt/cli.py`). The goal is one
    element, so a hostile value never becomes options or a shell word.
    """
    arguments = ["agent"]
    if endpoint not in (None, "default"):
        arguments += ["--endpoint", endpoint]
    arguments += ["run", goal]
    if wait:
        arguments.append("--wait")
    return arguments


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


def pod_env(
    *,
    principal_secret: str,
    nova_api_url: str | None = None,
    token_url: str,
) -> list[k8s.V1EnvVar]:
    """The environment of the agent pod: Nova's URL, the token endpoint and the principal.

    Nothing secret is a literal: the principal's `client-id` and `client-secret` arrive through
    `secretKeyRef` from `principal_secret`, the same shape as the dbt and delta pods.
    """
    url = (nova_api_url or "").strip() or DEFAULT_NOVA_API_URL
    return [
        k8s.V1EnvVar(name=NOVA_API_URL_ENV, value=url),
        k8s.V1EnvVar(name="PIPELINE_TOKEN_URL", value=token_url),
        _secret_env("PIPELINE_CLIENT_ID", principal_secret, "client-id"),
        _secret_env("PIPELINE_CLIENT_SECRET", principal_secret, "client-secret"),
    ]


class AgentPodOperator(KubernetesPodOperator):
    """One `agent` task, run in a pod of the pinned agent image.

    The image comes from the task's `agent.image` when it is explicit, else from the loader's
    `PIPELINE_AGENT_IMAGE`, read at execution time so a DAG still parses on an install without
    the agent image. The image is pulled on every run, because its tag is mutable and a rebuilt
    image has to reach the next pod.
    """

    def __init__(
        self,
        *,
        pipeline: str,
        owner_group: str,
        goal: str,
        endpoint: str | None,
        image: str | None,
        principal_secret: str,
        namespace: str,
        **kwargs,
    ) -> None:
        self.pipeline = pipeline
        self.owner_group = owner_group
        self.goal = goal
        self.endpoint = endpoint
        self.principal_secret = principal_secret
        super().__init__(
            namespace=namespace,
            image=image,  # `default`/absent is resolved in execute from PIPELINE_AGENT_IMAGE
            image_pull_policy="Always",
            cmds=["stardelt"],
            arguments=agent_arguments(goal, endpoint=endpoint, wait=True),
            labels={
                "app.kubernetes.io/name": "stardelt-agent-task",
                "stardelt.io/pipeline": pipeline,
                f"stardelt.io/group.{owner_group}": "true",
            },
            security_context=k8s.V1PodSecurityContext(
                run_as_non_root=True,
                run_as_user=65532,
                run_as_group=65532,
                fs_group=65532,
                seccomp_profile=k8s.V1SeccompProfile(type="RuntimeDefault"),
            ),
            container_security_context=k8s.V1SecurityContext(
                allow_privilege_escalation=False,
                capabilities=k8s.V1Capabilities(drop=["ALL"]),
            ),
            automount_service_account_token=False,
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
        """Give the pod its image and the principal's environment, then run it."""
        if not self.image or self.image == "default":
            self.image = (os.environ.get(IMAGE_ENV) or "").strip() or DEFAULT_IMAGE
        self.env_vars = list(self.env_vars) + pod_env(
            principal_secret=self.principal_secret,
            nova_api_url=os.environ.get(NOVA_API_URL_ENV) or DEFAULT_NOVA_API_URL,
            token_url=_required("PIPELINE_TOKEN_URL"),
        )
        return super().execute(context)
