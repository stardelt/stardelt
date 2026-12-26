"""A `kind: agent` task: its plan rules, its argv, its pod environment and its operator.

The pure parts (`agent_arguments`, `pod_env`) import no Airflow, so most of this file runs in
the plain pytest job. The operator itself needs the Kubernetes provider, so the tests that
build it importorskip it, as test_delta_snapshot.py and test_dbt.py do.
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

pytest.importorskip("kubernetes")

from stardelt_pipelines import agent  # noqa: E402
from stardelt_pipelines.agent import (  # noqa: E402
    DEFAULT_IMAGE,
    DEFAULT_NOVA_API_URL,
    agent_arguments,
    pod_env,
)
from stardelt_pipelines.plan import PlanError, plan  # noqa: E402


def resource(**spec):
    return {"metadata": {"name": "daily"}, "spec": spec}


def principal(name="pipeline-analytics", group="analytics"):
    return {
        "metadata": {"name": name},
        "spec": {"ownerGroup": group},
        "status": {"ready": True, "secretName": f"sp-{name}"},
    }


def owned(*tasks, **spec):
    spec.setdefault("ownerGroup", "analytics")
    spec.setdefault("runAs", "pipeline-analytics")
    return resource(tasks=list(tasks), **spec), "team", {"pipeline-analytics": principal()}


def agent_task(name="diagnose", *, goal="find the cause", **agent_block):
    block = {
        "goal": goal,
        "budget": {"maxModelTokens": 1000, "maxToolCalls": 5, "maxMinutes": 2},
    }
    block.update(agent_block)
    return {"name": name, "kind": "agent", "agent": block}


# --- the argv: one list, the CLI's order, no shell --------------------------------------------


def test_the_arguments_are_never_a_shell_string():
    goal = 's3://x/$(id);y\n"quoted"'
    args = agent_arguments(goal)
    assert args == ["agent", "run", goal, "--wait"]
    assert args.count(goal) == 1
    assert sum(goal in item for item in args) == 1
    assert all(isinstance(item, str) for item in args)


def test_the_endpoint_comes_before_run_and_default_is_omitted():
    assert agent_arguments("g", endpoint="shop-model-1") == [
        "agent",
        "--endpoint",
        "shop-model-1",
        "run",
        "g",
        "--wait",
    ]
    assert agent_arguments("g", endpoint="default") == ["agent", "run", "g", "--wait"]
    assert agent_arguments("g", endpoint=None, wait=False) == ["agent", "run", "g"]


# --- the pod environment: no literal credential -----------------------------------------------


def test_pod_env_maps_the_principal_to_secret_key_refs_only(monkeypatch):
    canary = "canary-client-secret-value"
    monkeypatch.setenv("PIPELINE_CLIENT_SECRET", canary)
    env = pod_env(
        principal_secret="sp-pipeline-analytics",
        nova_api_url=None,
        token_url="https://id.example/realms/stardelt/token",
    )
    by_name = {item.name: item for item in env}
    assert by_name["STARDELT_NOVA_API_URL"].value == DEFAULT_NOVA_API_URL
    assert by_name["PIPELINE_TOKEN_URL"].value == "https://id.example/realms/stardelt/token"
    for name, key in (
        ("PIPELINE_CLIENT_ID", "client-id"),
        ("PIPELINE_CLIENT_SECRET", "client-secret"),
    ):
        assert by_name[name].value is None
        reference = by_name[name].value_from.secret_key_ref
        assert reference.name == "sp-pipeline-analytics"
        assert reference.key == key
    assert canary not in [item.value for item in env if item.value]


def test_pod_env_keeps_an_explicit_nova_url():
    env = pod_env(
        principal_secret="sp-pipeline-analytics",
        nova_api_url="http://nova.test:8080",
        token_url="https://id.example/token",
    )
    by_name = {item.name: item for item in env}
    assert by_name["STARDELT_NOVA_API_URL"].value == "http://nova.test:8080"


# --- the plan: the CRD's sentences for an agent block -----------------------------------------


def test_plan_accepts_an_agent_task_and_carries_its_goal_image_and_model():
    p = plan(
        *owned(
            agent_task(
                goal="find the cause",
                image="ghcr.io/stardelt/agent:v1@sha256:" + "a" * 64,
                model="shop-model-1",
                tools=["catalog", "sql_read"],
            )
        )
    )
    (diagnose,) = p.tasks
    assert diagnose.kind == "agent"
    assert diagnose.agent_goal == "find the cause"
    assert diagnose.agent_image == "ghcr.io/stardelt/agent:v1@sha256:" + "a" * 64
    assert diagnose.agent_model == "shop-model-1"


def test_plan_defaults_agent_image_and_model_to_default():
    (diagnose,) = plan(*owned(agent_task())).tasks
    assert (diagnose.agent_image, diagnose.agent_model) == ("default", "default")


def test_an_agent_task_needs_owner_group_and_run_as():
    with pytest.raises(PlanError) as error:
        plan(resource(tasks=[agent_task()]), "team")
    assert str(error.value) == (
        "an agent task runs as the group principal of its pipeline: set ownerGroup and runAs"
    )
    with pytest.raises(PlanError, match="ownerGroup and runAs"):
        plan(resource(tasks=[agent_task()], ownerGroup="analytics"), "team")


def test_an_agent_task_needs_an_agent_block():
    with pytest.raises(PlanError) as error:
        plan(*owned({"name": "diagnose", "kind": "agent"}))
    assert str(error.value) == "an agent task needs an agent block"
    with pytest.raises(PlanError) as error:
        plan(*owned({"name": "diagnose", "kind": "agent", "agent": "not a map"}))
    assert str(error.value) == "an agent task needs an agent block"


def test_only_an_agent_task_has_an_agent_block():
    task = {"name": "load", "kind": "sql", "sql": "SELECT 1", "agent": agent_task()["agent"]}
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert str(error.value) == "only an agent task has an agent block"


def test_an_agent_block_accepts_only_its_five_keys():
    task = agent_task()
    task["agent"]["connection"] = "crm-db"
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert str(error.value) == (
        "an agent task accepts only agent.goal, agent.image, agent.model, agent.tools and "
        "agent.budget"
    )


@pytest.mark.parametrize(
    "goal",
    ["", "   ", "x" * 4001, 42, None],
)
def test_an_agent_goal_is_one_to_4000_characters(goal):
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(goal=goal)))
    assert str(error.value) == "an agent goal is 1 to 4000 characters"


@pytest.mark.parametrize(
    "image",
    [
        "ghcr.io/evil/agent",
        "ghcr.io/stardelt/agent",
        "ghcr.io/stardelt/agent:",
        "ghcr.io/stardelt/agent:bad tag",
        "ghcr.io/stardelt/agent@sha256:xyz",
        7,
    ],
)
def test_an_agent_image_must_be_default_or_the_agent_image(image):
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(image=image)))
    assert str(error.value) == (
        "an agent image is `default` or ghcr.io/stardelt/agent, by tag, by digest, or both"
    )


@pytest.mark.parametrize("model", ["../x", "Bad_Model", "a" * 64, "a-", 7])
def test_an_agent_model_must_be_default_or_a_model_endpoint(model):
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(model=model)))
    assert str(error.value) == "an agent model is `default` or the name of a ModelEndpoint"


def test_an_agent_task_names_known_tools_at_most_once_and_at_most_16():
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(tools=["catalog", "shell"])))
    assert str(error.value) == "an agent task names an unknown tool `shell`"
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(tools=["catalog", "catalog"])))
    assert str(error.value) == "an agent task names each tool once"
    with pytest.raises(PlanError) as error:
        plan(*owned(agent_task(tools=["catalog"] * 17)))
    assert str(error.value) == "an agent task names at most 16 tools"


@pytest.mark.parametrize(
    "budget, message",
    [
        ({"maxModelTokens": 0, "maxToolCalls": 5, "maxMinutes": 2},
         "an agent budget's maxModelTokens is 1 to 10000000"),
        ({"maxModelTokens": 10000001, "maxToolCalls": 5, "maxMinutes": 2},
         "an agent budget's maxModelTokens is 1 to 10000000"),
        ({"maxModelTokens": 1000, "maxToolCalls": 0, "maxMinutes": 2},
         "an agent budget's maxToolCalls is 1 to 1000"),
        ({"maxModelTokens": 1000, "maxToolCalls": 1001, "maxMinutes": 2},
         "an agent budget's maxToolCalls is 1 to 1000"),
        ({"maxModelTokens": 1000, "maxToolCalls": 5, "maxMinutes": 0},
         "an agent budget's maxMinutes is 1 to 1440"),
        ({"maxModelTokens": 1000, "maxToolCalls": 5, "maxMinutes": 1441},
         "an agent budget's maxMinutes is 1 to 1440"),
        ({"maxModelTokens": True, "maxToolCalls": 5, "maxMinutes": 2},
         "an agent budget's maxModelTokens is 1 to 10000000"),
        ({"maxModelTokens": "1000", "maxToolCalls": 5, "maxMinutes": 2},
         "an agent budget's maxModelTokens is 1 to 10000000"),
    ],
)
def test_an_agent_budget_is_bounded(budget, message):
    task = agent_task()
    task["agent"]["budget"] = budget
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert str(error.value) == message


def test_an_agent_budget_has_only_its_three_keys():
    task = agent_task()
    task["agent"]["budget"]["maxSteps"] = 3
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert str(error.value) == (
        "an agent budget accepts only maxModelTokens, maxToolCalls and maxMinutes"
    )


def test_an_agent_task_cannot_name_a_connection():
    task = agent_task()
    task["connection"] = "crm-db"
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert str(error.value) == (
        "an agent task cannot name a connection: its pod reaches only Nova"
    )


def test_an_agent_task_cannot_declare_writes():
    task = agent_task()
    task["writes"] = ["warehouse.gold.events"]
    with pytest.raises(PlanError) as error:
        plan(*owned(task))
    assert "only a sql, notebook or spark-pipeline task declares writes" in str(error.value)


# --- the operator: the pod it builds ----------------------------------------------------------


def operator(**overrides):
    values = dict(
        task_id="diagnose",
        pipeline="daily",
        owner_group="analytics",
        goal="find the cause",
        endpoint=None,
        image=None,
        principal_secret="sp-pipeline-analytics",
        namespace="stardelt",
    )
    values.update(overrides)
    return agent.AgentPodOperator(**values)


def cli_parser():
    python_dir = str(Path(__file__).resolve().parents[2] / "python")
    if python_dir not in sys.path:
        sys.path.insert(0, python_dir)
    cli = pytest.importorskip(
        "stardelt.cli",
        reason="the stardelt package is not installed in this test environment",
    )
    return cli._parser()


def test_the_pod_runs_the_cli_with_the_principal_environment(monkeypatch):
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    captured = {}

    def fake_execute(self, context):
        captured.update(
            image=self.image,
            image_pull_policy=self.image_pull_policy,
            cmds=list(self.cmds),
            arguments=list(self.arguments),
            env_vars=list(self.env_vars),
            security_context=self.security_context,
            container_security_context=self.container_security_context,
            automount_service_account_token=self.automount_service_account_token,
            labels=dict(self.labels),
        )

    monkeypatch.setattr(agent.KubernetesPodOperator, "execute", fake_execute)
    monkeypatch.setenv("PIPELINE_TOKEN_URL", "https://id.example/realms/stardelt/token")
    monkeypatch.delenv(agent.IMAGE_ENV, raising=False)
    monkeypatch.delenv("STARDELT_NOVA_API_URL", raising=False)

    goal = 's3://x/$(id);y\n"quoted"'
    operator(goal=goal).execute({})

    assert captured["image"] == DEFAULT_IMAGE
    assert captured["image_pull_policy"] == "Always"
    assert captured["cmds"] == ["stardelt"]
    assert captured["arguments"] == ["agent", "run", goal, "--wait"]
    assert captured["arguments"].count(goal) == 1
    parser = cli_parser()
    parsed = parser.parse_args(captured["arguments"])
    assert (parsed.command, parsed.agent_command, parsed.goal) == ("agent", "run", goal)
    assert parsed.endpoint is None and parsed.wait is True

    by_name = {item.name: item for item in captured["env_vars"]}
    assert by_name["STARDELT_NOVA_API_URL"].value == DEFAULT_NOVA_API_URL
    assert by_name["PIPELINE_TOKEN_URL"].value == "https://id.example/realms/stardelt/token"
    assert by_name["PIPELINE_CLIENT_ID"].value is None
    ref = by_name["PIPELINE_CLIENT_ID"].value_from.secret_key_ref
    assert (ref.name, ref.key) == ("sp-pipeline-analytics", "client-id")
    ref = by_name["PIPELINE_CLIENT_SECRET"].value_from.secret_key_ref
    assert (ref.name, ref.key) == ("sp-pipeline-analytics", "client-secret")

    assert captured["automount_service_account_token"] is False
    security = captured["security_context"]
    assert security.run_as_non_root is True
    assert (security.run_as_user, security.run_as_group, security.fs_group) == (65532, 65532, 65532)
    assert security.seccomp_profile.type == "RuntimeDefault"
    assert captured["container_security_context"].allow_privilege_escalation is False
    assert captured["labels"] == {
        "app.kubernetes.io/name": "stardelt-agent-task",
        "stardelt.io/pipeline": "daily",
        "stardelt.io/group.analytics": "true",
    }


def test_an_agent_task_can_name_an_endpoint_and_explicit_image(monkeypatch):
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    captured = {}

    def fake_execute(self, context):
        captured.update(image=self.image, arguments=list(self.arguments))

    monkeypatch.setattr(agent.KubernetesPodOperator, "execute", fake_execute)
    monkeypatch.setenv("PIPELINE_TOKEN_URL", "https://id.example/realms/stardelt/token")
    monkeypatch.setenv("PIPELINE_AGENT_IMAGE", "ghcr.io/stardelt/agent:from-env")
    monkeypatch.delenv("STARDELT_NOVA_API_URL", raising=False)

    operator(endpoint="shop-model-1").execute({})
    assert captured["image"] == "ghcr.io/stardelt/agent:from-env"
    assert captured["arguments"] == [
        "agent",
        "--endpoint",
        "shop-model-1",
        "run",
        "find the cause",
        "--wait",
    ]
    parser = cli_parser()
    parsed = parser.parse_args(captured["arguments"])
    assert (parsed.endpoint, parsed.goal, parsed.wait) == (
        "shop-model-1",
        "find the cause",
        True,
    )

    explicit = "ghcr.io/stardelt/agent:v2@sha256:" + "b" * 64
    operator(image=explicit).execute({})
    assert captured["image"] == explicit


def test_the_built_pod_turns_service_links_off(monkeypatch):
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    from types import SimpleNamespace

    pod = SimpleNamespace(spec=SimpleNamespace(enable_service_links=True))
    monkeypatch.setattr(
        agent.KubernetesPodOperator,
        "build_pod_request_obj",
        lambda self, context=None, **kwargs: pod,
    )
    built = operator().build_pod_request_obj()
    assert built.spec.enable_service_links is False
