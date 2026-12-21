"""Tests for `stardelt setup vscode` (stardelt.vscode_setup). They write into a temporary data directory."""

import json
import sys
import tomllib
from pathlib import Path

import pytest

from stardelt import login, vscode_setup

NOVA = "https://alpha.dev.stardelt.io"
KERNEL = Path("kernels") / "stardelt-alpha-dev-stardelt-io" / "kernel.json"


def env(tmp_path, **extra):
    return {"JUPYTER_DATA_DIR": str(tmp_path), **extra}


def test_it_writes_a_kernelspec_that_starts_the_stardelt_kernel(tmp_path):
    path = vscode_setup.install(env(tmp_path), host=NOVA, spark_host="spark.alpha.dev.stardelt.io")
    assert path == tmp_path / KERNEL and path.exists()
    spec = json.loads(path.read_text())
    assert spec["argv"][0] == sys.executable
    assert spec["argv"][1:4] == ["-m", "stardelt.kernel", "-f"]
    assert spec["argv"][4] == "{connection_file}"
    assert spec["display_name"] == "stardelt — alpha.dev.stardelt.io"
    assert spec["env"]["SPARK_REMOTE"] == "sc://spark.alpha.dev.stardelt.io:443/;use_ssl=true;token=__TOKEN__"


def test_it_takes_the_host_from_the_stored_sign_in(tmp_path):
    environ = env(tmp_path, HOME=str(tmp_path / "home"))
    login.save(
        environ,
        {"access_token": "stored-token", "issuer": "https://id.example", "host": "https://nova.example"},
    )
    path = vscode_setup.install(environ, spark_host="spark.example")
    assert path == tmp_path / "kernels" / "stardelt-nova-example" / "kernel.json"
    spec = json.loads(path.read_text())
    assert spec["display_name"] == "stardelt — nova.example"
    assert spec["env"]["STARDELT_NOVA_URL"] == "https://nova.example"
    assert spec["env"]["SPARK_REMOTE"] == "sc://spark.example:443/;use_ssl=true;token=__TOKEN__"


def test_an_unknown_host_is_a_value_error_naming_both_ways(tmp_path):
    with pytest.raises(ValueError) as caught:
        vscode_setup.install(env(tmp_path))
    assert "--host https://<nova> login" in str(caught.value)


def test_the_spark_host_can_be_overridden(tmp_path):
    path = vscode_setup.install(env(tmp_path), host=NOVA, spark_host="spark.elsewhere.example")
    spec = json.loads(path.read_text())
    assert spec["env"]["SPARK_REMOTE"] == "sc://spark.elsewhere.example:443/;use_ssl=true;token=__TOKEN__"


def test_a_cluster_names_the_per_cluster_front(tmp_path):
    path = vscode_setup.install(env(tmp_path), host=NOVA, cluster="analytics")
    assert path == tmp_path / "kernels" / "stardelt-analytics-alpha-dev-stardelt-io" / "kernel.json"
    spec = json.loads(path.read_text())
    assert spec["display_name"] == "stardelt — analytics on alpha.dev.stardelt.io"
    assert spec["env"]["SPARK_REMOTE"] == "sc://spark-analytics.alpha.dev.stardelt.io:443/;use_ssl=true;token=__TOKEN__"


def test_a_cluster_is_required_for_a_spark_host(tmp_path):
    with pytest.raises(ValueError) as caught:
        vscode_setup.install(env(tmp_path), host=NOVA)
    assert "needs a cluster" in str(caught.value)


def test_a_cluster_name_that_is_not_a_kubernetes_name_is_a_value_error(tmp_path):
    with pytest.raises(ValueError) as caught:
        vscode_setup.install(env(tmp_path), host=NOVA, cluster="Analytics/EU")
    assert "not a Spark cluster name" in str(caught.value)


def test_the_extra_declares_ipykernel():
    project = Path(__file__).resolve().parents[1] / "pyproject.toml"
    data = tomllib.loads(project.read_text())
    assert "ipykernel" in data["project"]["optional-dependencies"]["jupyter"]


def test_install_mcp_defaults_to_the_stdio_bridge_and_writes_no_secret(tmp_path):
    user = tmp_path / "user"
    environ = {"VSCODE_USER_DIR": str(user), "STARDELT_TOKEN": "stardelt-secret-token"}
    path = vscode_setup.install_mcp(environ, host=NOVA)
    assert path == user / "mcp.json"
    data = json.loads(path.read_text())
    assert data["servers"]["stardelt"] == {
        "type": "stdio",
        "command": sys.executable,
        "args": ["-m", "stardelt", "mcp"],
        "env": {"STARDELT_NOVA_URL": NOVA},
    }
    text = path.read_text()
    assert "stardelt-secret-token" not in text
    assert "access_token" not in text and "Bearer" not in text


def test_install_mcp_in_a_workspace_preserves_other_servers(tmp_path):
    config = tmp_path / ".vscode" / "mcp.json"
    config.parent.mkdir(parents=True)
    config.write_text(json.dumps({"servers": {"other": {"type": "stdio", "command": "other"}}}))
    path = vscode_setup.install_mcp(env(tmp_path), host=NOVA, workspace=tmp_path)
    assert path == config
    data = json.loads(path.read_text())
    assert data["servers"]["other"] == {"type": "stdio", "command": "other"}
    assert data["servers"]["stardelt"]["type"] == "stdio"


def test_install_mcp_url_uses_direct_http(tmp_path):
    environ = env(tmp_path, XDG_CONFIG_HOME=str(tmp_path / "config"))
    path = vscode_setup.install_mcp(environ, host=NOVA, mcp_url=True)
    assert path == tmp_path / "config" / "Code" / "User" / "mcp.json"
    data = json.loads(path.read_text())
    assert data["servers"]["stardelt"] == {"type": "http", "url": f"{NOVA}/api/mcp"}


def test_install_mcp_refuses_invalid_existing_json(tmp_path):
    config = tmp_path / ".vscode" / "mcp.json"
    config.parent.mkdir(parents=True)
    config.write_text("{not json")
    with pytest.raises(ValueError) as caught:
        vscode_setup.install_mcp(env(tmp_path), host=NOVA, workspace=tmp_path)
    assert "not valid JSON" in str(caught.value)
    assert config.read_text() == "{not json"
